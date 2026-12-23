/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.scm.dc;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterManagerConfigurationProto;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.StatefulService;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceDefinition;
import org.apache.hadoop.hdds.scm.net.NetConstants;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DataCenterManager manages the persisted data center relationships of the
 * cluster: the host map (which data centers host the replicas of a source
 * data center) and the shadow data centers (data centers that should not be
 * used for new writes). A data center can be shadowed manually by the
 * operator or automatically by {@link DataCenterAutoShadowMonitor}; the
 * effective shadow set is the union of both.
 */
public class DataCenterManager extends StatefulService<DataCenterManagerConfigurationProto> {
  public static final Logger LOG = LoggerFactory.getLogger(DataCenterManager.class);

  private static final String SERVICE_NAME = DataCenterManager.class.getSimpleName();

  public static final StatefulServiceDefinition<DataCenterManagerConfigurationProto> SERVICE_DEFINITION =
      new StatefulServiceDefinition<>(SERVICE_NAME, DataCenterManagerConfigurationProto.parser());

  private final StorageContainerManager scm;
  private final SCMContext scmContext;
  private final ReentrantLock lock;
  private final AtomicReference<DataCenterManagerConfiguration> configRef;
  private final AtomicBoolean initialized;
  private final DataCenterAutoShadowMetrics autoShadowMetrics;

  public DataCenterManager(StorageContainerManager scm) {
    super(scm.getStatefulServiceStateManager(), SERVICE_DEFINITION);
    this.scm = scm;
    this.scmContext = scm.getScmContext();

    this.lock = new ReentrantLock();
    this.initialized = new AtomicBoolean(false);
    this.configRef = new AtomicReference<>();
    this.autoShadowMetrics = DataCenterAutoShadowMetrics.create();
    scm.getSCMServiceManager().register(this);
  }

  @Override
  public void notifyStatusChanged() {
    if (!scmContext.isLeader()) {
      return;
    }
    lock.lock();
    try {
      start();
    } catch (InvalidDataCenterManagerConfigurationException e) {
      LOG.warn("Could not start DataCenterManager on raft/safe-mode " +
          "status change.", e);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public boolean shouldRun() {
    return false;
  }

  @Override
  public void start() throws InvalidDataCenterManagerConfigurationException {
    lock.lock();
    try {
      DataCenterManagerConfigurationProto proto;
      try {
        proto = readConfiguration();
      } catch (IOException e) {
        throw new InvalidDataCenterManagerConfigurationException("Could not " +
            "retrieve persisted configuration while starting " +
            "DataCenterManager as an SCMService. Will not start now.", e);
      }
      DataCenterManagerConfiguration configuration =
          DataCenterManagerConfiguration.fromProtobuf(proto);
      LOG.info("Persisted configuration for DataCenterManager: " + configuration);

      this.configRef.set(configuration);
      this.initialized.set(true);
      autoShadowMetrics.setAutoShadowDataCenters(configuration.getAutoShadow());
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void stop() {
    lock.lock();
    try {
      initialized.set(false);
      autoShadowMetrics.unregister();
    } finally {
      lock.unlock();
    }
  }

  public Map<String, List<String>> getHostMap() throws SCMException {
    checkInitialized();
    return configRef.get().getHostMap();
  }

  public void setHostMap(Map<String, List<String>> hostMap) throws IOException, TimeoutException {
    lock.lock();
    try {
      checkInitialized();
      LOG.debug("Setting HostMap from " + configRef.get().getHostMap() + " to " + hostMap + ".");
      DataCenterManagerConfiguration conf = configRef.get().copy();
      conf.setHostMap(hostMap);
      saveConfiguration(conf.toProtobufBuilder().build());
      configRef.set(conf);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Returns the effective shadow data centers, i.e. the union of the manual
   * and the automatic shadow data centers.
   */
  public List<String> getShadow() throws SCMException {
    checkInitialized();
    return configRef.get().getEffectiveShadow();
  }

  public List<String> getManualShadow() throws SCMException {
    checkInitialized();
    return configRef.get().getShadow();
  }

  public List<String> getAutoShadow() throws SCMException {
    checkInitialized();
    return configRef.get().getAutoShadow();
  }

  public ShadowState getShadowState() throws SCMException {
    checkInitialized();
    DataCenterManagerConfiguration configuration = configRef.get();
    return new ShadowState(configuration.getShadow(), configuration.getAutoShadow(),
        configuration.getEffectiveShadow());
  }

  /**
   * Returns whether the source data center or any of its host data centers is
   * automatically shadowed.
   */
  public boolean isAutoShadowedMapping(String sourceDataCenter) throws SCMException {
    checkInitialized();
    return isAutoShadowedMapping(configRef.get(), sourceDataCenter);
  }

  /**
   * Sets the manual shadow data centers and closes the pipelines which have a
   * datanode in any effective shadow data center.
   *
   * @return the number of closed pipelines
   */
  public int setShadow(List<String> shadow) throws IOException, TimeoutException {
    lock.lock();
    try {
      checkInitialized();
      LOG.debug("Setting manual Shadow from {} to {}.", configRef.get().getShadow(), shadow);
      List<String> shadowDataCenters = shadow == null ? Collections.emptyList() : shadow;
      validateDataCenters(shadowDataCenters);
      DataCenterManagerConfiguration conf = configRef.get().copy();
      conf.setShadow(shadowDataCenters);
      saveConfiguration(conf.toProtobufBuilder().build());
      configRef.set(conf);
      int closedPipelines = closePipelines(conf.getEffectiveShadow(), false);
      LOG.info("Set manual shadow data centers to {} and closed {} pipelines.", shadowDataCenters, closedPipelines);
      return closedPipelines;
    } finally {
      lock.unlock();
    }
  }

  int addAutoShadow(List<String> dataCenters) throws IOException, TimeoutException {
    return addAutoShadow(dataCenters, null).getClosedPipelines();
  }

  AutoShadowResult addAutoShadow(List<String> dataCenters, Set<String> eligibleDataCenters)
      throws IOException, TimeoutException {
    lock.lock();
    try {
      checkInitialized();
      if (dataCenters == null || dataCenters.isEmpty()) {
        return AutoShadowResult.empty();
      }
      validateDataCenters(dataCenters);
      DataCenterManagerConfiguration current = configRef.get();
      LinkedHashSet<String> autoShadow = new LinkedHashSet<>(current.getAutoShadow());
      LinkedHashSet<String> additions = new LinkedHashSet<>(dataCenters);
      additions.removeAll(autoShadow);
      // The monitor evaluates outside this lock. Recheck against the current
      // manual and automatic shadow snapshot before publishing its decision.
      LinkedHashSet<String> suppressed = suppressLastDataCenter(
          additions, eligibleDataCenters, current.getEffectiveShadow());
      additions.removeAll(suppressed);
      if (additions.isEmpty()) {
        return new AutoShadowResult(Collections.emptySet(), suppressed, 0);
      }

      autoShadow.addAll(additions);
      DataCenterManagerConfiguration conf = current.copy();
      conf.setAutoShadow(new ArrayList<>(autoShadow));
      // Publish only the configuration which the state manager accepted.
      saveConfiguration(conf.toProtobufBuilder().build());
      configRef.set(conf);
      autoShadowMetrics.setAutoShadowDataCenters(autoShadow.size());
      additions.forEach(dataCenter -> autoShadowMetrics.setAutoShadow(dataCenter, true));
      int closedPipelines = closePipelines(new ArrayList<>(additions), true);
      LOG.warn("Automatically shadowed data centers {} and closed {} pipelines.", additions, closedPipelines);
      return new AutoShadowResult(additions, suppressed, closedPipelines);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Clears the automatic shadow ownership of a data center.
   *
   * @return true if the data center was automatically shadowed
   */
  public boolean clearAutoShadow(String dataCenter) throws IOException, TimeoutException {
    lock.lock();
    try {
      checkInitialized();
      DataCenterManagerConfiguration current = configRef.get();
      List<String> autoShadow = new ArrayList<>(current.getAutoShadow());
      if (!autoShadow.remove(dataCenter)) {
        return false;
      }
      DataCenterManagerConfiguration conf = current.copy();
      conf.setAutoShadow(autoShadow);
      saveConfiguration(conf.toProtobufBuilder().build());
      configRef.set(conf);
      autoShadowMetrics.setAutoShadowDataCenters(autoShadow.size());
      autoShadowMetrics.setAutoShadow(dataCenter, false);
      LOG.info("Cleared automatic shadow ownership for data center {}.", dataCenter);
      return true;
    } finally {
      lock.unlock();
    }
  }

  int reconcileAutoShadowPipelines() throws IOException {
    lock.lock();
    try {
      checkInitialized();
      return closePipelines(configRef.get().getAutoShadow(), true);
    } finally {
      lock.unlock();
    }
  }

  DataCenterAutoShadowMetrics getAutoShadowMetrics() {
    return autoShadowMetrics;
  }

  /**
   * Returns whether the persisted configuration has been loaded into memory.
   */
  boolean isInitialized() {
    return initialized.get();
  }

  private static LinkedHashSet<String> suppressLastDataCenter(Set<String> additions,
      Set<String> eligibleDataCenters, List<String> effectiveShadow) {
    LinkedHashSet<String> suppressed = new LinkedHashSet<>();
    if (eligibleDataCenters == null || eligibleDataCenters.isEmpty()) {
      return suppressed;
    }

    LinkedHashSet<String> currentlyUnshadowed = new LinkedHashSet<>(eligibleDataCenters);
    currentlyUnshadowed.removeAll(effectiveShadow);
    LinkedHashSet<String> newlyShadowed = new LinkedHashSet<>(additions);
    newlyShadowed.retainAll(currentlyUnshadowed);
    if (!currentlyUnshadowed.isEmpty() && newlyShadowed.containsAll(currentlyUnshadowed)) {
      suppressed.addAll(newlyShadowed);
    }
    return suppressed;
  }

  private static boolean isAutoShadowedMapping(DataCenterManagerConfiguration configuration,
      String sourceDataCenter) {
    if (sourceDataCenter == null) {
      return false;
    }
    Set<String> autoShadow = new LinkedHashSet<>(configuration.getAutoShadow());
    return autoShadow.contains(sourceDataCenter) ||
        configuration.getHostMap().getOrDefault(sourceDataCenter, Collections.emptyList())
            .stream().anyMatch(autoShadow::contains);
  }

  private int closePipelines(List<String> shadowDataCenters, boolean recordAutoShadowMetrics) throws IOException {
    if (shadowDataCenters.isEmpty()) {
      return 0;
    }
    NetworkTopology topology = scm.getScmNodeManager().getClusterNetworkTopologyMap();
    int dataCenterLevel = PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(topology, SERVICE_NAME);
    int closedPipelines = 0;
    for (String dataCenterName : new LinkedHashSet<>(shadowDataCenters)) {
      if (recordAutoShadowMetrics) {
        autoShadowMetrics.incrementPipelineClosureAttempt(dataCenterName);
      }
      try {
        closedPipelines += scm.getPipelineManager().closePipelines(pipeline -> pipeline.getNodes().stream()
            .anyMatch(datanode -> isNodeInDataCenter(datanode, dataCenterName, dataCenterLevel)));
        if (recordAutoShadowMetrics) {
          autoShadowMetrics.incrementPipelineClosureSuccess(dataCenterName);
        }
      } catch (IOException ex) {
        LOG.error("Failed to close pipelines for shadow data center {}.", dataCenterName, ex);
        throw ex;
      }
    }
    return closedPipelines;
  }

  private static boolean isNodeInDataCenter(DatanodeDetails datanode, String dataCenterName, int dataCenterLevel) {
    if (datanode == null || datanode.getNetworkLocation() == null) {
      return false;
    }
    // Do not resolve the data center node from the network topology: once all
    // the datanodes of a data center are dead, its topology node is removed.
    String[] location = datanode.getNetworkLocation().split(NetConstants.PATH_SEPARATOR_STR);
    return location.length >= dataCenterLevel && dataCenterName.equals(location[dataCenterLevel - 1]);
  }

  private void validateDataCenters(List<String> dataCenters) throws SCMException {
    if (dataCenters.isEmpty()) {
      return;
    }
    NetworkTopology topology = scm.getScmNodeManager().getClusterNetworkTopologyMap();
    int dataCenterLevel = PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(topology, SERVICE_NAME);
    Map<String, Node> dataCenterNodes = topology.getNodes(dataCenterLevel)
        .stream().collect(Collectors.toMap(Node::getNetworkName, node -> node));
    for (String dataCenter : dataCenters) {
      if (!dataCenterNodes.containsKey(dataCenter)) {
        throw new SCMException("Unknown data center " + dataCenter,
            SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
      }
    }
  }

  void checkInitialized() throws SCMException {
    if (!initialized.get()) {
      throw new SCMException(SCMException.ResultCodes.DATA_CENTER_MANAGER_NOT_READY);
    }
  }

  static final class AutoShadowResult {
    private final List<String> addedDataCenters;
    private final List<String> suppressedDataCenters;
    private final int closedPipelines;

    private AutoShadowResult(Set<String> addedDataCenters, Set<String> suppressedDataCenters, int closedPipelines) {
      this.addedDataCenters = Collections.unmodifiableList(new ArrayList<>(addedDataCenters));
      this.suppressedDataCenters = Collections.unmodifiableList(new ArrayList<>(suppressedDataCenters));
      this.closedPipelines = closedPipelines;
    }

    static AutoShadowResult empty() {
      return new AutoShadowResult(Collections.emptySet(), Collections.emptySet(), 0);
    }

    List<String> getAddedDataCenters() {
      return addedDataCenters;
    }

    List<String> getSuppressedDataCenters() {
      return suppressedDataCenters;
    }

    int getClosedPipelines() {
      return closedPipelines;
    }
  }

  /**
   * Immutable snapshot of all shadow configuration views.
   */
  public static final class ShadowState {
    private final List<String> manualShadow;
    private final List<String> autoShadow;
    private final List<String> effectiveShadow;

    private ShadowState(List<String> manualShadow, List<String> autoShadow, List<String> effectiveShadow) {
      this.manualShadow = Collections.unmodifiableList(new ArrayList<>(manualShadow));
      this.autoShadow = Collections.unmodifiableList(new ArrayList<>(autoShadow));
      this.effectiveShadow = Collections.unmodifiableList(new ArrayList<>(effectiveShadow));
    }

    public List<String> getManualShadow() {
      return manualShadow;
    }

    public List<String> getAutoShadow() {
      return autoShadow;
    }

    public List<String> getEffectiveShadow() {
      return effectiveShadow;
    }
  }

}
