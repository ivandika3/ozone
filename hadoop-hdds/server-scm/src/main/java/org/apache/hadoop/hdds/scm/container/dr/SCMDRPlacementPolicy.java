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

package org.apache.hadoop.hdds.scm.container.dr;

import static org.apache.hadoop.hdds.utils.CollectionUtils.safeList;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Chooses the single remote target for open-container DR replication.
 */
public class SCMDRPlacementPolicy {

  private static final Logger LOG = LoggerFactory.getLogger(SCMDRPlacementPolicy.class);

  private final DataCenterManager dataCenterManager;
  private final DataRecoveryTargetChooser dataRecoveryTargetChooser;
  private final NetworkTopology networkTopology;
  private final int dataCenterLevel;
  private final boolean supportDR;

  public SCMDRPlacementPolicy(DataCenterManager dataCenterManager,
      PlacementPolicy dataRecoveryPlacementPolicy,
      NetworkTopology networkTopology) {
    // Target replicas use container placement, not a DR pipeline-count allowance.
    this(dataCenterManager, dataRecoveryPlacementPolicy::chooseDatanodes,
        networkTopology, Objects.requireNonNull(dataRecoveryPlacementPolicy,
            "dataRecoveryPlacementPolicy").supportDR());
  }

  SCMDRPlacementPolicy(DataCenterManager dataCenterManager,
      DataRecoveryTargetChooser dataRecoveryTargetChooser,
      NetworkTopology networkTopology) {
    this(dataCenterManager, dataRecoveryTargetChooser, networkTopology, true);
  }

  SCMDRPlacementPolicy(DataCenterManager dataCenterManager,
      DataRecoveryTargetChooser dataRecoveryTargetChooser,
      NetworkTopology networkTopology, boolean supportDR) {
    this.dataCenterManager = dataCenterManager;
    this.dataRecoveryTargetChooser = Objects.requireNonNull(
        dataRecoveryTargetChooser, "dataRecoveryTargetChooser");
    this.networkTopology = networkTopology;
    this.dataCenterLevel = networkTopology == null ? -1 :
        PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(networkTopology);
    this.supportDR = supportDR;
  }

  public boolean supportDR() {
    return supportDR;
  }

  public Result chooseTarget(List<DatanodeDetails> sourceDns,
      List<DatanodeDetails> candidateTargets) {
    return chooseTarget(sourceDns, candidateTargets, 0L);
  }

  public Result chooseTarget(List<DatanodeDetails> sourceDns,
      List<DatanodeDetails> candidateTargets, long dataSizeRequired) {
    String sourceDataCenter = sourceDataCenter(sourceDns);
    if (sourceDataCenter == null) {
      return Result.failure("DR sources must belong to a single source data center");
    }

    Map<String, List<String>> hostMap;
    Set<String> shadowDataCenters;
    Set<String> autoShadowDataCenters;
    try {
      hostMap = dataCenterManager.getHostMap();
      shadowDataCenters = new HashSet<>(dataCenterManager.getShadow());
      autoShadowDataCenters = new HashSet<>(dataCenterManager.getAutoShadow());
    } catch (SCMException ex) {
      return Result.failure("DataCenterManager is not ready: " + ex.getMessage());
    }

    List<String> hostDataCenters = hostMap.getOrDefault(sourceDataCenter,
        Collections.emptyList());
    if (hostDataCenters.isEmpty()) {
      return Result.failure("No host data center configured for " +
          sourceDataCenter);
    }
    if (autoShadowDataCenters.contains(sourceDataCenter) ||
        hostDataCenters.stream().anyMatch(autoShadowDataCenters::contains)) {
      return Result.failure("DR source mapping for " + sourceDataCenter +
          " is paused because a configured data center is automatically shadowed");
    }
    Set<String> eligibleHostDataCenters = hostDataCenters.stream()
        .filter(host -> !shadowDataCenters.contains(host))
        .collect(Collectors.toSet());
    if (eligibleHostDataCenters.isEmpty()) {
      return Result.failure("No eligible target datanode found for " +
          sourceDataCenter);
    }

    List<DatanodeDetails> eligibleCandidates = new ArrayList<>();
    List<DatanodeDetails> excludedNodes = new ArrayList<>(safeList(sourceDns));
    for (DatanodeDetails target : safeList(candidateTargets)) {
      String targetDataCenter = dataCenter(target);
      if (targetDataCenter != null && eligibleHostDataCenters
          .contains(targetDataCenter)) {
        eligibleCandidates.add(target);
      } else {
        excludedNodes.add(target);
      }
    }
    if (eligibleCandidates.isEmpty()) {
      return Result.failure("No eligible target datanode found for " +
          sourceDataCenter);
    }

    excludeNodesOutsideCandidates(eligibleCandidates, excludedNodes);
    DatanodeDetails target = chooseWithDataRecoveryPolicy(sourceDns,
        excludedNodes, dataSizeRequired);
    if (target == null) {
      return Result.failure("No eligible target datanode found for " +
          sourceDataCenter);
    }

    if (eligibleCandidates.stream().anyMatch(candidate ->
        candidate.getID().equals(target.getID()))) {
      String targetDataCenter = dataCenter(target);
      return Result.success(target, sourceDataCenter, targetDataCenter);
    }

    return Result.failure("No eligible target datanode found for " +
        sourceDataCenter);
  }

  /**
   * Returns whether DR for the source data center is paused because the
   * source data center or one of its host data centers is automatically
   * shadowed. Returns true if the shadow state cannot be read.
   */
  public boolean isAutoShadowedMapping(String sourceDataCenter) {
    if (sourceDataCenter == null || dataCenterManager == null) {
      return false;
    }
    try {
      return dataCenterManager.isAutoShadowedMapping(sourceDataCenter);
    } catch (SCMException ex) {
      LOG.warn("Unable to read automatic shadow state for DR source mapping {}.", sourceDataCenter, ex);
      return true;
    }
  }

  private void excludeNodesOutsideCandidates(
      List<DatanodeDetails> eligibleCandidates,
      List<DatanodeDetails> excludedNodes) {
    if (networkTopology == null) {
      return;
    }
    Set<DatanodeID> eligible = eligibleCandidates.stream()
        .map(DatanodeDetails::getID)
        .collect(Collectors.toSet());
    Set<DatanodeID> excluded = excludedNodes.stream()
        .map(DatanodeDetails::getID)
        .collect(Collectors.toSet());
    for (Node node : networkTopology.getNodes(networkTopology.getMaxLevel())) {
      if (node instanceof DatanodeDetails) {
        DatanodeDetails datanode = (DatanodeDetails) node;
        if (!eligible.contains(datanode.getID()) &&
            excluded.add(datanode.getID())) {
          excludedNodes.add(datanode);
        }
      }
    }
  }

  private DatanodeDetails chooseWithDataRecoveryPolicy(
      List<DatanodeDetails> sourceDns, List<DatanodeDetails> excludedNodes,
      long dataSizeRequired) {
    try {
      // Due to the fallback mechanism, we should explicitly exclude the source DC DNs
      // otherwise, the placement policy can fallback to the source DC.
      List<DatanodeDetails> chosen = dataRecoveryTargetChooser.choose(
          new ArrayList<>(sourceDns), new ArrayList<>(excludedNodes),
          Collections.emptyList(), 1, 0L, dataSizeRequired);
      if (chosen == null || chosen.isEmpty()) {
        return null;
      }
      return chosen.get(0);
    } catch (IOException ex) {
      return null;
    }
  }

  private String sourceDataCenter(List<DatanodeDetails> sourceDns) {
    String sourceDataCenter = null;
    for (DatanodeDetails sourceDn : sourceDns) {
      String current = dataCenter(sourceDn);
      if (current == null) {
        return null;
      }
      if (sourceDataCenter == null) {
        sourceDataCenter = current;
      } else if (!Objects.equals(sourceDataCenter, current)) {
        return null;
      }
    }
    return sourceDataCenter;
  }

  public String dataCenter(DatanodeDetails datanode) {
    if (datanode == null) {
      return null;
    }
    // The datanode might not have the network topology info
    // we can fetch from network topology
    if (StringUtils.isEmpty(datanode.getNetworkLocation())) {
      datanode = PlacementPolicyDataCenterAwareUtils.getDatanodeDetailsFromNetworkTopology(
              networkTopology, datanode, LOG);
    }
    Node dataCenter = PlacementPolicyDataCenterAwareUtils
        .resolveDataCenterFromNetworkLocation(datanode.getNetworkLocation(),
            networkTopology, dataCenterLevel);
    return dataCenter == null ? null : dataCenter.getNetworkName();
  }

  interface DataRecoveryTargetChooser {
    List<DatanodeDetails> choose(List<DatanodeDetails> usedNodes,
        List<DatanodeDetails> excludedNodes, List<DatanodeDetails> favoredNodes,
        int nodesRequired, long metadataSizeRequired, long dataSizeRequired) throws IOException;
  }

  /**
   * Placement decision result.
   */
  public static final class Result {
    private final boolean success;
    private final DatanodeDetails target;
    private final String sourceDataCenter;
    private final String targetDataCenter;
    private final String reason;

    private Result(boolean success, DatanodeDetails target,
        String sourceDataCenter, String targetDataCenter, String reason) {
      this.success = success;
      this.target = target;
      this.sourceDataCenter = sourceDataCenter;
      this.targetDataCenter = targetDataCenter;
      this.reason = reason;
    }

    static Result success(DatanodeDetails target, String sourceDataCenter,
        String targetDataCenter) {
      return new Result(true, target, sourceDataCenter, targetDataCenter, null);
    }

    static Result failure(String reason) {
      return new Result(false, null, null, null, reason);
    }

    public boolean isSuccess() {
      return success;
    }

    public DatanodeDetails getTarget() {
      return target;
    }

    public String getSourceDataCenter() {
      return sourceDataCenter;
    }

    public String getTargetDataCenter() {
      return targetDataCenter;
    }

    public String getReason() {
      return reason;
    }
  }
}
