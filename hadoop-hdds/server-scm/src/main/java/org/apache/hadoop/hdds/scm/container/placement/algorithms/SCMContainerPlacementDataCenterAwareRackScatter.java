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

package org.apache.hadoop.hdds.scm.container.placement.algorithms;

import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.MIN_DC_TOPOLOGY_LEVEL;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.RACK_LEVEL_FROM_LEAF;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.getDataCenterLevel;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.getPreferredDcFromReplicas;
import static org.apache.hadoop.hdds.scm.exceptions.SCMException.ResultCodes.FAILED_TO_FIND_HEALTHY_NODES;
import static org.apache.hadoop.hdds.scm.exceptions.SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * EC container placement policy which combines RackScatter behavior and
 * data-center awareness. Nodes are selected from a single candidate DC and
 * then scattered across as many racks as possible in that DC.
 */
public final class SCMContainerPlacementDataCenterAwareRackScatter
    extends SCMContainerPlacementRackScatter {
  public static final Logger LOG =
      LoggerFactory.getLogger(SCMContainerPlacementDataCenterAwareRackScatter.class);

  private final DataCenterManager dataCenterManager;
  private final int dcLevelFromRoot;

  public SCMContainerPlacementDataCenterAwareRackScatter(
      final NodeManager nodeManager,
      final DataCenterManager dataCenterManager,
      final ConfigurationSource conf,
      final NetworkTopology networkTopology,
      final boolean fallback,
      final SCMContainerPlacementMetrics metrics) {
    super(nodeManager, conf, networkTopology, fallback, metrics);
    this.dataCenterManager = Objects.requireNonNull(dataCenterManager,
        "DataCenterManager must not be null for "
            + SCMContainerPlacementDataCenterAwareRackScatter.class
            .getSimpleName());
    int maxLevel = networkTopology.getMaxLevel();
    if (maxLevel < MIN_DC_TOPOLOGY_LEVEL) {
      String message = String.format(
          "NetworkTopology level not correct for %s. "
              + "Need at least %d levels (root/dc/rack/node), but found %d.",
          this.getClass().getSimpleName(), MIN_DC_TOPOLOGY_LEVEL, maxLevel);
      LOG.error(message);
      throw new RuntimeException(message);
    }
    this.dcLevelFromRoot = getDataCenterLevel(networkTopology);
  }

  @Override
  @SuppressWarnings({"checkstyle:parameternumber"})
  protected List<DatanodeDetails> chooseDatanodesInternal(
      List<DatanodeDetails> usedNodes,
      final List<DatanodeDetails> excludedNodes,
      final List<DatanodeDetails> favoredNodes,
      final int nodesRequired, final long metadataSizeRequired,
      final long dataSizeRequired) throws SCMException {
    final NetworkTopology networkTopology = getNetworkTopology();
    if (nodesRequired <= 0) {
      throw new SCMException("num of nodes required to choose should bigger than 0, "
          + "but the given num is " + nodesRequired, null);
    }
    if (getMetrics() != null) {
      getMetrics().incrDatanodeRequestCount(nodesRequired);
    }

    final List<DatanodeDetails> effectiveUsedNodes = usedNodes == null ? Collections.emptyList() : usedNodes;
    final List<DatanodeDetails> effectiveExcludedNodes =
        excludedNodes == null ? Collections.emptyList() : excludedNodes;
    checkEnoughAvailableNodes(effectiveUsedNodes, effectiveExcludedNodes, nodesRequired);
    final List<DatanodeDetails> mutableFavoredNodes = getValidFavoredNodes(favoredNodes,
        effectiveExcludedNodes, metadataSizeRequired, dataSizeRequired);
    List<Node> candidateDCs = getCandidateDataCenters();
    if (candidateDCs.isEmpty()) {
      throw new SCMException("No candidate data centers available. "
          + "All data centers may be shadow or unavailable.", FAILED_TO_FIND_SUITABLE_NODE);
    }

    Node preferredDC = getPreferredDataCenterFromDns(effectiveUsedNodes, candidateDCs);
    if (preferredDC == null) {
      // If no usable used node exists, fallback to excludedNodes,
      // because an excludedNodes is also a used node, just an ineligible used node.
      // (eg: many replicas are decommissioning see: ReplicationManagerUtil#getExcludedAndUsedNodes).
      preferredDC = getPreferredDataCenterFromDns(effectiveExcludedNodes, candidateDCs);
    }
    if (preferredDC != null) {
      // Keep the same semantics as SCMContainerPlacementDataCenterAware:
      // once a preferred DC is identified, placement is constrained to that DC only.
      candidateDCs = Collections.singletonList(preferredDC);
    }

    SCMException lastException = null;
    for (Node dc : candidateDCs) {
      try {
        List<Node> racks = getAllRacksInDataCenter(dc);
        if (racks.isEmpty()) {
          continue;
        }
        List<DatanodeDetails> usedInDc = filterNodesInScope(effectiveUsedNodes, dc);
        List<DatanodeDetails> excludedInDc = filterNodesInScope(effectiveExcludedNodes, dc);
        List<DatanodeDetails> favoredInDc = filterNodesInScope(mutableFavoredNodes, dc);
        Map<Node, Integer> usedRacksCntMap = new HashMap<>();
        for (Node node : usedInDc) {
          Node rack = networkTopology.getAncestor(node, RACK_LEVEL_FROM_LEAF);
          if (rack != null) {
            usedRacksCntMap.merge(rack, 1, Math::addExact);
          }
        }
        List<Node> unavailableRacks = findRacksWithOnlyExcludedNodesInDc(
            excludedInDc, usedRacksCntMap, dc);
        racks.removeAll(unavailableRacks);
        int requiredReplicationFactor = effectiveUsedNodes.size() + nodesRequired;
        int racksRequired = getRequiredRackCountInScope(dc, requiredReplicationFactor, unavailableRacks.size());
        // ExcludeNode does not mean that the rack where the node resides is unusable;
        // the rack can still be used, excludeNode is usually an abnormal or "to be offline" replica,
        // Therefore, simply avoid selecting the same racks as the usedNodes in the first
        int additionalRacksRequired = Math.min(nodesRequired, racksRequired - usedRacksCntMap.size());
        int maxReplicasPerRack = getMaxReplicasPerRack(requiredReplicationFactor, racksRequired);
        racks = sortRackWithExcludedNodes(racks, excludedInDc, usedRacksCntMap);
        List<Node> unavailableNodes = new ArrayList<>(effectiveUsedNodes);
        unavailableNodes.addAll(excludedInDc);
        if (racks.size() < additionalRacksRequired) {
          throw new SCMException("Number of available racks in dc " + dc.getNetworkFullPath()
              + " is less than required. available=" + racks.size() + " required="
              + additionalRacksRequired, FAILED_TO_FIND_SUITABLE_NODE);
        }

        // First, select from all unused racks (usedNodes racks).
        Set<DatanodeDetails> chosenNodes = new LinkedHashSet<>(
            chooseNodesFromRacks(racks, unavailableNodes, favoredInDc,
                additionalRacksRequired, metadataSizeRequired, dataSizeRequired,
                maxReplicasPerRack, usedRacksCntMap, maxReplicasPerRack));
        if (chosenNodes.size() < additionalRacksRequired) {
          throw new SCMException("Chosen nodes from unique racks do not satisfy requirement. "
              + "chosen=" + chosenNodes.size() + " required=" + additionalRacksRequired,
              FAILED_TO_FIND_HEALTHY_NODES);
        }

        // Then, select from used racks (usedNodes racks) too.
        if (chosenNodes.size() < nodesRequired) {
          // Shuffle the used racks so that extra replicas do not always land on the same racks (HDDS-17910).
          List<Node> usedRacks = new ArrayList<>(usedRacksCntMap.keySet());
          Collections.shuffle(usedRacks);
          racks = sortRackWithExcludedNodes(racks, excludedInDc, usedRacksCntMap);
          racks.addAll(usedRacks);
          chosenNodes.addAll(chooseNodesFromRacks(racks, unavailableNodes, favoredInDc,
              nodesRequired - chosenNodes.size(), metadataSizeRequired, dataSizeRequired,
              Integer.MAX_VALUE, usedRacksCntMap, maxReplicasPerRack));
        }
        if (nodesRequired != chosenNodes.size()) {
          throw new SCMException("Chosen nodes size does not match requirement. chosen="
              + chosenNodes.size() + " required=" + nodesRequired,
              FAILED_TO_FIND_HEALTHY_NODES);
        }
        List<DatanodeDetails> result = new ArrayList<>(chosenNodes);
        // Prevent placement policy degradation, which leads to more "misReplicationCount" after migration.
        ContainerPlacementStatus placementStatus = verifyPlacementImprovement(
            effectiveUsedNodes, chosenNodes, requiredReplicationFactor);
        LOG.debug("Chosen nodes from dc {}: {}. isPolicySatisfied: {}",
            dc.getNetworkFullPath(), result, placementStatus.isPolicySatisfied());
        return result;
      } catch (SCMException ex) {
        LOG.debug("Failed to choose nodes in data center {}", dc.getNetworkFullPath(), ex);
        lastException = ex;
      }
    }

    SCMException.ResultCodes resultCode = lastException == null
        ? FAILED_TO_FIND_SUITABLE_NODE
        : lastException.getResult();
    throw new SCMException("Unable to find enough datanodes from any candidate data center. "
        + "usedNodes=" + effectiveUsedNodes + ", excludedNodes=" + effectiveExcludedNodes
        + ", nodesRequired=" + nodesRequired
        + (lastException == null ? "" : ", lastReason=" + lastException.getMessage()),
        lastException, resultCode);
  }

  private void checkEnoughAvailableNodes(List<DatanodeDetails> usedNodes,
      List<DatanodeDetails> excludedNodes, int nodesRequired) throws SCMException {
    final NetworkTopology networkTopology = getNetworkTopology();
    final List<Node> availableNodes = networkTopology.getNodes(networkTopology.getMaxLevel());
    final int totalNodesCount = availableNodes.size();
    availableNodes.removeAll(excludedNodes);
    availableNodes.removeAll(usedNodes);
    if (availableNodes.size() < nodesRequired) {
      throw new SCMException("Not enough datanodes to choose. " +
          "TotalNodes = " + totalNodesCount +
          " AvailableNodes = " + availableNodes.size() +
          " RequiredNodes = " + nodesRequired +
          " ExcludedNodes = " + excludedNodes.size() +
          " UsedNodes = " + usedNodes.size(),
          FAILED_TO_FIND_SUITABLE_NODE);
    }
  }

  /** @return the valid favored nodes which are not excluded, in random order. */
  private List<DatanodeDetails> getValidFavoredNodes(List<DatanodeDetails> favoredNodes,
      List<DatanodeDetails> excludedNodes, long metadataSizeRequired, long dataSizeRequired) {
    final List<DatanodeDetails> mutableFavoredNodes = new ArrayList<>();
    if (favoredNodes != null) {
      for (DatanodeDetails datanodeDetails : favoredNodes) {
        if (isValidNode(datanodeDetails, metadataSizeRequired, dataSizeRequired)) {
          mutableFavoredNodes.add(datanodeDetails);
        }
      }
      Collections.shuffle(mutableFavoredNodes);
    }
    mutableFavoredNodes.removeAll(excludedNodes);
    return mutableFavoredNodes;
  }

  private ContainerPlacementStatus verifyPlacementImprovement(
      List<DatanodeDetails> usedNodes, Set<DatanodeDetails> chosenNodes,
      int requiredReplicationFactor) throws SCMException {
    List<DatanodeDetails> newPlacement =
        new ArrayList<>(usedNodes.size() + chosenNodes.size());
    newPlacement.addAll(usedNodes);
    newPlacement.addAll(chosenNodes);
    ContainerPlacementStatus placementStatus =
        validateContainerPlacement(newPlacement, requiredReplicationFactor);
    if (!placementStatus.isPolicySatisfied()) {
      ContainerPlacementStatus initialPlacementStatus =
          validateContainerPlacement(usedNodes, requiredReplicationFactor);
      if (initialPlacementStatus.misReplicationCount()
          < placementStatus.misReplicationCount()) {
        Node initialPreferredDc = getPreferredDataCenterFromDns(usedNodes);
        Node newPreferredDc = getPreferredDataCenterFromDns(newPlacement);
        String errorMsg = "ContainerPlacementPolicy not met."
            + "initialPreferredDc: " + initialPreferredDc + ", newPreferredDc " + newPreferredDc
            + " Reason: " + placementStatus.misReplicatedReason()
            + " Initial Used nodes mis-replication Count: "
            + initialPlacementStatus.misReplicationCount()
            + " Used nodes + Chosen nodes mis-replication Count: "
            + placementStatus.misReplicationCount();
        if (isSameDataCenter(initialPreferredDc, newPreferredDc)) {
          throw new SCMException(errorMsg, FAILED_TO_FIND_SUITABLE_NODE);
        } else {
          // If the newly selected replicas cause the preferred data center switch, this may increase
          // the requiredRacks due to the new data center having more racks,
          // thereby increasing the misReplicationCount.
          LOG.warn(errorMsg);
        }
      }
    }
    return placementStatus;
  }

  private List<Node> findRacksWithOnlyExcludedNodesInDc(List<DatanodeDetails> excludedNodes,
      Map<Node, Integer> usedRacksCntMap, Node dc) {
    final NetworkTopology networkTopology = getNetworkTopology();
    if (excludedNodes == null || excludedNodes.isEmpty()) {
      return Collections.emptyList();
    }
    List<Node> unavailableRacks = new ArrayList<>();
    Set<Node> excludedNodeRacks = new HashSet<>();
    for (Node node : excludedNodes) {
      Node rack = networkTopology.getAncestor(node, RACK_LEVEL_FROM_LEAF);
      if (rack != null && !usedRacksCntMap.containsKey(rack) && node.isDescendant(dc)) {
        excludedNodeRacks.add(rack);
      }
    }
    Set<Node> exc = new HashSet<>(excludedNodes);
    for (Node rack : excludedNodeRacks) {
      String rackPath = rack.getNetworkFullPath();
      if (networkTopology.getNode(rackPath) == null) {
        continue;
      }
      Node node = networkTopology.chooseRandom(rackPath, exc);
      if (node == null) {
        unavailableRacks.add(rack);
      }
    }
    return unavailableRacks;
  }

  private List<DatanodeDetails> filterNodesInScope(List<DatanodeDetails> nodes, Node scope) {
    if (nodes == null || nodes.isEmpty()) {
      return new ArrayList<>();
    }
    return nodes.stream().filter(n -> n != null && n.isDescendant(scope))
        .collect(Collectors.toList());
  }

  private List<Node> getAllRacksInDataCenter(Node dc) {
    final NetworkTopology networkTopology = getNetworkTopology();
    int rackLevelFromRoot = networkTopology.getMaxLevel() - RACK_LEVEL_FROM_LEAF;
    List<Node> racks = networkTopology.getNodes(rackLevelFromRoot).stream()
        .filter(r -> r.isDescendant(dc))
        .collect(Collectors.toList());
    Collections.shuffle(racks);
    return racks;
  }

  private List<String> getShadowDataCenters() throws SCMException {
    if (dataCenterManager == null) {
      return Collections.emptyList();
    }
    List<String> shadow = dataCenterManager.getShadow();
    return shadow == null ? Collections.emptyList() : shadow;
  }

  /**
   * Return all available DCs based on the network topology, excluding shadowDC.
   */
  private List<Node> getCandidateDataCenters() throws SCMException {
    final NetworkTopology networkTopology = getNetworkTopology();
    List<String> shadowDataCenters = getShadowDataCenters();
    List<Node> dataCenters = new ArrayList<>(networkTopology.getNodes(dcLevelFromRoot));
    Collections.shuffle(dataCenters);
    if (shadowDataCenters == null || shadowDataCenters.isEmpty()) {
      return dataCenters;
    }
    return dataCenters.stream()
        .filter(dc -> !shadowDataCenters.contains(dc.getNetworkName()))
        .collect(Collectors.toList());
  }

  /**
   * Based on the provided nodes, the DC with the most DN among the candidate DC is selected as the preferred DC.
   */
  private Node getPreferredDataCenterFromDns(List<DatanodeDetails> nodes, List<Node> candidateDcs) {
    Node preferred = PlacementPolicyDataCenterAwareUtils
        .getPreferredDataCenterFromDns(nodes, getNetworkTopology());
    return preferred != null && candidateDcs.contains(preferred) ? preferred : null;
  }

  private int getRequiredRackCountInScope(Node dc, int numReplicas, int excludedRackCount) {
    final NetworkTopology networkTopology = getNetworkTopology();
    int racksInDc = (int) networkTopology.getNodes(networkTopology.getMaxLevel() - RACK_LEVEL_FROM_LEAF)
        .stream()
        .filter(r -> r.isDescendant(dc))
        .count() - excludedRackCount;
    return Math.min(Math.max(racksInDc, 1), numReplicas);
  }

  @Override
  protected int getRequiredRackCount(int numReplicas, int excludedRackCount,
      List<DatanodeDetails> dns) {
    Node preferredDc = getPreferredDataCenterFromDns(dns);
    if (preferredDc != null) {
      return getRequiredRackCountInScope(preferredDc, numReplicas, excludedRackCount);
    }
    // No preferred DC can be inferred from replicas: fallback to root scope
    // behavior from RackScatter (global rack count, no DC constraint).
    // This should not normally happen;
    // a DN using this placement strategy should explicitly belong to a specific DC.
    LOG.warn("No preferred data center found for dns {}", dns);
    return super.getRequiredRackCount(numReplicas, excludedRackCount);
  }

  /**
   * Default validateContainerPlacement in SCMCommonPlacementPolicy is based on
   * global rack count and does not enforce single-DC placement semantics.
   * For dc-aware rack-scatter, replicas must be in one preferred DC while
   * spreading across racks inside that scope.
   */
  @Override
  public ContainerPlacementStatus validateContainerPlacement(
      List<DatanodeDetails> datanodeDetailsList, int replicas) {
    final NetworkTopology networkTopology = getNetworkTopology();
    if (replicas == 1) {
      return datanodeDetailsList.isEmpty() ? getInvalidPlacement() : getValidPlacement();
    }
    int rackLevel = networkTopology.getMaxLevel() - 1;
    List<DatanodeDetails> dns = PlacementPolicyDataCenterAwareUtils
        .getDatanodeDetailsFromNetworkTopology(networkTopology, datanodeDetailsList, LOG);
    Node preferredDataCenter = PlacementPolicyDataCenterAwareUtils
        .getPreferredDataCenterFromDns(dns, networkTopology);
    Node preferredScopeNode = preferredDataCenter == null
        ? networkTopology.getNode("/")
        : preferredDataCenter;

    int requiredRacks = getRequiredRackCount(replicas, 0, datanodeDetailsList);
    int numRacks = (int) networkTopology.getNodes(rackLevel).stream()
        .filter(n -> n.isDescendant(preferredScopeNode))
        .distinct()
        .count();
    List<Integer> rackReplicaCnts = new ArrayList<>(dns.stream()
        .filter(d -> d.isDescendant(preferredScopeNode))
        .map(d -> networkTopology.getAncestor(d, 1))
        .filter(Objects::nonNull)
        .collect(Collectors.groupingBy(Function.identity(),
            Collectors.reducing(0, e -> 1, Integer::sum)))
        .values());

    int currentRacks = rackReplicaCnts.size();
    int totalReplicasInInput = (int) dns.stream().distinct().count();
    int replicasUnderScope = (int) dns.stream()
        .filter(d -> d.isDescendant(preferredScopeNode))
        .distinct()
        .count();
    if (replicas < requiredRacks) {
      requiredRacks = replicas;
    }
    int maxReplicasPerRack = getMaxReplicasPerRack(replicas,
        Math.min(requiredRacks, numRacks));
    maxReplicasPerRack += Math.max(0, dns.size() - replicas);

    return new ContainerPlacementStatusDefaultWithScope(currentRacks,
        requiredRacks, numRacks, maxReplicasPerRack, rackReplicaCnts,
        preferredScopeNode.getNetworkFullPath(), replicasUnderScope,
        totalReplicasInInput);
  }

  private Node getPreferredDataCenterFromDns(List<DatanodeDetails> dns) {
    return PlacementPolicyDataCenterAwareUtils
        .getPreferredDataCenterFromDns(dns, getNetworkTopology());
  }

  /**
   * Prefer deleting from non-preferred DC when one replica index is
   * over-replicated.
   */
  @Override
  protected Comparator<Node> createDeleteOrderComparator(
      Map<Node, Integer> placementGroupCntMap, int replicaId, Set<ContainerReplica> replicas) {
    Node preferredDc = PlacementPolicyDataCenterAwareUtils
        .getPreferredDcFromReplicas(getNetworkTopology(), replicas, LOG);
    Comparator<Node> base = super.createDeleteOrderComparator(placementGroupCntMap, replicaId, replicas);
    return (o1, o2) -> {
      boolean o1Preferred =
          PlacementPolicyDataCenterAwareUtils.isUnderPreferredDc(
              o1, preferredDc);
      boolean o2Preferred =
          PlacementPolicyDataCenterAwareUtils.isUnderPreferredDc(
              o2, preferredDc);
      if (o1Preferred != o2Preferred) {
        return Boolean.compare(o1Preferred, o2Preferred);
      }
      return base.compare(o1, o2);
    };
  }

  /**
   * Reuse the default rack-level mis-replication copy plan, and additionally
   * include copyable replicas located outside the preferred DC. Those replicas
   * will be treated as "to be removed" by MisReplicationHandler and therefore
   * trigger migration into the preferred DC.
   */
  @Override
  public Set<ContainerReplica> replicasToCopyToFixMisreplication(
      Map<ContainerReplica, Boolean> replicas) {
    Set<ContainerReplica> copyReplicaSet =
        new HashSet<>(super.replicasToCopyToFixMisreplicationByRack(replicas));
    Node preferredDc = getPreferredDcFromReplicas(getNetworkTopology(), replicas.keySet(), LOG);
    PlacementPolicyDataCenterAwareUtils.addOutOfDcReplicasToCopySet(
        copyReplicaSet, replicas, preferredDc, this::getPlacementGroup);
    return copyReplicaSet;
  }

  private boolean isSameDataCenter(Node dc1, Node dc2) {
    if (dc1 == dc2) {
      return true;
    }
    if (dc1 == null || dc2 == null) {
      return false;
    }
    return dc1.getNetworkFullPath().equals(dc2.getNetworkFullPath());
  }
}
