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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMService;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.server.events.EventHandler;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Evaluates data center datanode availability for automatic shadowing.
 */
public final class DataCenterAutoShadowMonitor
    implements SCMService, EventHandler<DatanodeDetails> {
  private static final Logger LOG =
      LoggerFactory.getLogger(DataCenterAutoShadowMonitor.class);

  private final StorageContainerManager scm;
  private final SCMContext scmContext;
  private final DataCenterManager dataCenterManager;
  private final DataCenterAutoShadowConfig config;
  private final DataCenterAutoShadowMetrics metrics;
  // Guards shutdown and ownership of monitorThread.
  private final Object lifecycleLock = new Object();
  private final Object wakeup = new Object();
  private volatile boolean runImmediately;
  private boolean shutdown;
  private Thread monitorThread;

  public DataCenterAutoShadowMonitor(StorageContainerManager scm,
      DataCenterManager dataCenterManager,
      DataCenterAutoShadowConfig config) {
    this.scm = scm;
    this.scmContext = scm.getScmContext();
    this.dataCenterManager = dataCenterManager;
    this.config = config;
    this.metrics = dataCenterManager.getAutoShadowMetrics();
    config.setReconfigurationListener(this::notifyConfigurationChanged);
    scm.getSCMServiceManager().register(this);
  }

  @Override
  public void notifyStatusChanged() {
    start();
    triggerEvaluation();
  }

  @Override
  public boolean shouldRun() {
    return config.isEnabled() &&
        dataCenterManager.isInitialized() &&
        scmContext.isLeaderReady() &&
        !scmContext.isInSafeMode();
  }

  @Override
  public String getServiceName() {
    return DataCenterAutoShadowMonitor.class.getSimpleName();
  }

  @Override
  public void start() {
    synchronized (lifecycleLock) {
      if (shutdown || monitorThread != null) {
        return;
      }
      monitorThread = new Thread(this::run,
          scmContext.threadNamePrefix() + getServiceName());
      monitorThread.setDaemon(true);
      monitorThread.start();
    }
  }

  @Override
  public void stop() {
    Thread thread;
    synchronized (lifecycleLock) {
      thread = monitorThread;
      // Detach before joining so status notifications never wait for the
      // current evaluation to finish.
      monitorThread = null;
    }
    if (thread != null) {
      thread.interrupt();
      if (thread != Thread.currentThread()) {
        try {
          thread.join();
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  public void shutdown() {
    synchronized (lifecycleLock) {
      shutdown = true;
    }
    stop();
  }

  @Override
  public void onMessage(DatanodeDetails datanodeDetails,
      EventPublisher publisher) {
    triggerEvaluation();
  }

  private void triggerEvaluation() {
    synchronized (wakeup) {
      runImmediately = true;
      wakeup.notifyAll();
    }
  }

  private void notifyConfigurationChanged() {
    start();
    triggerEvaluation();
  }

  private void run() {
    Thread currentThread = Thread.currentThread();
    while (isMonitorThread(currentThread)) {
      try {
        if (shouldRun()) {
          evaluateAndApply();
        }
      } catch (Throwable ex) {
        LOG.error("Automatic data center shadow evaluation failed.", ex);
      }
      try {
        synchronized (wakeup) {
          if (!isMonitorThread(currentThread)) {
            return;
          }
          if (!runImmediately) {
            wakeup.wait(config.getReconciliationInterval().toMillis());
          }
          runImmediately = false;
        }
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private boolean isMonitorThread(Thread thread) {
    synchronized (lifecycleLock) {
      return monitorThread == thread;
    }
  }

  void evaluateAndApply() throws IOException, TimeoutException {
    if (!shouldRun()) {
      return;
    }
    if (scm.getContainerPlacementPolicy() == null ||
        !scm.getContainerPlacementPolicy().supportDR()) {
      LOG.debug("Skipping automatic data center shadow evaluation because "
          + "the placement policy does not support DR.");
      return;
    }

    Map<String, DataCenterNodeStats> observed = collectStats();
    Decision decision = evaluate(observed,
        new LinkedHashSet<>(dataCenterManager.getShadow()),
        new LinkedHashSet<>(dataCenterManager.getAutoShadow()),
        config.getUnavailablePercentage());
    Set<String> autoShadow =
        new LinkedHashSet<>(dataCenterManager.getAutoShadow());
    metrics.updateSnapshot(decision.getStats(), autoShadow);

    if (decision.getStats().size() < 2) {
      LOG.debug("Skipping automatic data center shadow evaluation because "
          + "fewer than two eligible data centers are known.");
      if (!autoShadow.isEmpty()) {
        dataCenterManager.reconcileAutoShadowPipelines();
      }
      return;
    }
    recordLastDataCenterSafetySuppressions(
        decision.getSuppressedDataCenters());
    if (!decision.getAutoShadowDataCenters().isEmpty()) {
      DataCenterManager.AutoShadowResult result =
          dataCenterManager.addAutoShadow(
              decision.getAutoShadowDataCenters(),
              decision.getStats().keySet());
      recordLastDataCenterSafetySuppressions(
          result.getSuppressedDataCenters());
    } else {
      dataCenterManager.reconcileAutoShadowPipelines();
    }
  }

  private void recordLastDataCenterSafetySuppressions(
      List<String> suppressedDataCenters) {
    if (!suppressedDataCenters.isEmpty()) {
      metrics.incrementLastDataCenterSafetySuppressions();
      suppressedDataCenters.forEach(
          metrics::incrementLastDataCenterSafetySuppression);
      LOG.error("Suppressed automatic shadowing for data centers {} because "
              + "all currently unshadowed eligible data centers breached the "
              + "unavailable datanode threshold.",
          suppressedDataCenters);
    }
  }

  private Map<String, DataCenterNodeStats> collectStats() {
    NetworkTopology topology =
        scm.getScmNodeManager().getClusterNetworkTopologyMap();
    if (topology == null ||
        topology.getMaxLevel() <
            PlacementPolicyDataCenterAwareUtils.MIN_DC_TOPOLOGY_LEVEL) {
      return Collections.emptyMap();
    }
    int dataCenterLevel =
        PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(topology);
    Map<String, DataCenterNodeCounts> counts = new LinkedHashMap<>();
    for (DatanodeDetails datanode : scm.getScmNodeManager().getAllNodes()) {
      NodeStatus status;
      try {
        status = scm.getScmNodeManager().getNodeStatus(datanode);
      } catch (NodeNotFoundException ex) {
        LOG.debug("Datanode {} disappeared while collecting automatic "
            + "shadow statistics.", datanode, ex);
        continue;
      }
      if (!isEligible(status)) {
        continue;
      }
      Node dataCenter =
          PlacementPolicyDataCenterAwareUtils.resolveDataCenterFromNetworkLocation(
              datanode.getNetworkLocation(), topology, dataCenterLevel);
      if (dataCenter == null) {
        LOG.warn("Unable to resolve data center for datanode {} at {}.",
            datanode, datanode.getNetworkLocation());
        continue;
      }
      counts.merge(dataCenter.getNetworkName(),
          DataCenterNodeCounts.forNode(isUnavailable(status)),
          DataCenterNodeCounts::add);
    }
    Map<String, DataCenterNodeStats> stats = new LinkedHashMap<>();
    counts.forEach((dataCenter, value) -> stats.put(dataCenter,
        value.toStats()));
    return stats;
  }

  // Decommissioned nodes are intentionally leaving the cluster, so they no
  // longer contribute to a data center's expected capacity or unavailable percentage.
  // Maintenance nodes remain eligible because they are expected to return.
  static boolean isEligible(NodeStatus status) {
    return status != null && !status.isDecommission();
  }

  static boolean isUnavailable(NodeStatus status) {
    return status != null &&
        (status.isDead() ||
            status.getHealth() ==
                org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeState.STALE ||
            status.isMaintenance());
  }

  static Decision evaluate(Map<String, DataCenterNodeStats> observedStats,
      Set<String> effectiveShadow, Set<String> autoShadow, int percentage) {
    Map<String, DataCenterNodeStats> stats = new LinkedHashMap<>();
    LinkedHashSet<String> breached = new LinkedHashSet<>();
    for (Map.Entry<String, DataCenterNodeStats> entry :
        observedStats.entrySet()) {
      DataCenterNodeStats current = entry.getValue()
          .withTriggerCount(percentage);
      stats.put(entry.getKey(), current);
      if (current.isBreached()) {
        breached.add(entry.getKey());
      }
    }

    LinkedHashSet<String> additions = new LinkedHashSet<>(breached);
    additions.removeAll(autoShadow);

    // A breached manually shadowed data center can gain automatic ownership
    // without changing the effective shadow set. Only additions which newly
    // shadow a data center can reduce the set of available data centers.
    LinkedHashSet<String> currentlyUnshadowed =
        new LinkedHashSet<>(stats.keySet());
    currentlyUnshadowed.removeAll(effectiveShadow);
    LinkedHashSet<String> newlyShadowed = new LinkedHashSet<>(additions);
    newlyShadowed.retainAll(currentlyUnshadowed);

    LinkedHashSet<String> suppressed = new LinkedHashSet<>();
    // Keep at least one eligible data center unshadowed. Ownership additions
    // for data centers already manually shadowed are not suppressed because
    // they do not further reduce availability.
    if (!currentlyUnshadowed.isEmpty() &&
        newlyShadowed.containsAll(currentlyUnshadowed)) {
      suppressed.addAll(newlyShadowed);
      additions.removeAll(suppressed);
    }
    return new Decision(stats, additions, suppressed);
  }

  private static final class DataCenterNodeCounts {
    private final int eligibleCount;
    private final int unavailableCount;

    private DataCenterNodeCounts(int eligibleCount, int unavailableCount) {
      this.eligibleCount = eligibleCount;
      this.unavailableCount = unavailableCount;
    }

    private static DataCenterNodeCounts forNode(boolean unavailable) {
      return new DataCenterNodeCounts(1, unavailable ? 1 : 0);
    }

    private DataCenterNodeCounts add(DataCenterNodeCounts other) {
      return new DataCenterNodeCounts(
          eligibleCount + other.eligibleCount,
          unavailableCount + other.unavailableCount);
    }

    private DataCenterNodeStats toStats() {
      return new DataCenterNodeStats(eligibleCount, unavailableCount);
    }
  }

  static final class DataCenterNodeStats {
    private final int eligibleCount;
    private final int unavailableCount;
    private final int triggerCount;

    DataCenterNodeStats(int eligibleCount, int unavailableCount) {
      this(eligibleCount, unavailableCount, 0);
    }

    private DataCenterNodeStats(int eligibleCount, int unavailableCount,
        int triggerCount) {
      this.eligibleCount = eligibleCount;
      this.unavailableCount = unavailableCount;
      this.triggerCount = triggerCount;
    }

    private DataCenterNodeStats withTriggerCount(int percentage) {
      // Adding 99 before integer division by 100 rounds any fractional
      // percentage result up to the next whole node.
      int trigger = Math.max(1,
          (eligibleCount * percentage + 99) / 100);
      return new DataCenterNodeStats(eligibleCount, unavailableCount, trigger);
    }

    boolean isBreached() {
      return eligibleCount > 0 && unavailableCount >= triggerCount;
    }

    int getEligibleCount() {
      return eligibleCount;
    }

    int getUnavailableCount() {
      return unavailableCount;
    }

    int getTriggerCount() {
      return triggerCount;
    }
  }

  static final class Decision {
    private final Map<String, DataCenterNodeStats> stats;
    private final List<String> autoShadowDataCenters;
    private final List<String> suppressedDataCenters;

    private Decision(Map<String, DataCenterNodeStats> stats,
        Set<String> autoShadowDataCenters,
        Set<String> suppressedDataCenters) {
      this.stats = Collections.unmodifiableMap(new LinkedHashMap<>(stats));
      this.autoShadowDataCenters = Collections.unmodifiableList(
          new ArrayList<>(autoShadowDataCenters));
      this.suppressedDataCenters = Collections.unmodifiableList(
          new ArrayList<>(suppressedDataCenters));
    }

    Map<String, DataCenterNodeStats> getStats() {
      return stats;
    }

    List<String> getAutoShadowDataCenters() {
      return autoShadowDataCenters;
    }

    List<String> getSuppressedDataCenters() {
      return suppressedDataCenters;
    }

    boolean isLastDataCenterSafetySuppressed() {
      return !suppressedDataCenters.isEmpty();
    }
  }
}
