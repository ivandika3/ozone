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

package org.apache.hadoop.hdds.scm.pipeline;

import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.RACK_LEVEL_FROM_LEAF;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.checkDataCenter;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.getCandidateDataCenters;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.getDataCenterLevel;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.getShadowDataCenters;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeManager;

/**
 * The PipelinePlacementPolicy for DC aware rack-scatter topology.
 * The topology rule is as follows:
 *   1. LEAF level is datanode.
 *   2. The parent level of LEAF level is RACK level
 *   3. The parent level of RACK level is DATACENTER level
 *   4. The top level is root.
 * The DataCenter level is always (networkTopology.maxLevel - 2).
 */
public class PipelinePlacementDataCenterAwareRackScatter
    extends PipelinePlacementPolicy {

  private final NetworkTopology networkTopology;
  private final int dcLevelFromRoot;
  private final DataCenterManager dataCenterManager;

  /**
   * Constructs a pipeline placement with considering network topology,
   * load balancing and rack awareness.
   *
   * @param nodeManager       NodeManager
   * @param stateManager      PipelineStateManagerImpl
   * @param dataCenterManager DataCenterManager for shadow DC and topology
   * @param conf              Configuration
   */
  public PipelinePlacementDataCenterAwareRackScatter(
      NodeManager nodeManager,
      PipelineStateManager stateManager,
      DataCenterManager dataCenterManager,
      ConfigurationSource conf,
      ReplicationType replicationType) {
    super(nodeManager, stateManager, conf, replicationType);
    this.networkTopology = nodeManager.getClusterNetworkTopologyMap();
    checkDataCenter(networkTopology, getClass().getSimpleName());
    this.dcLevelFromRoot = getDataCenterLevel(networkTopology);
    this.dataCenterManager = dataCenterManager;
  }

  @Override
  protected List<DatanodeDetails> chooseDatanodesInternal(
      List<DatanodeDetails> usedNodes, List<DatanodeDetails> excludedNodes,
      List<DatanodeDetails> favoredNodes,
      int nodesRequired, long metadataSizeRequired, long dataSizeRequired, boolean drEnabled) throws SCMException {
    List<DatanodeDetails> healthyNodes = filterViableNodes(excludedNodes, usedNodes,
        nodesRequired, metadataSizeRequired, dataSizeRequired, drEnabled);
    List<String> shadowDcs = getShadowDataCenters(dataCenterManager);
    Node preferredDC = PlacementPolicyDataCenterAwareUtils
        .getPreferredDataCenterFromDns(favoredNodes, networkTopology);
    List<Node> dataCenters = getCandidateDataCenters(networkTopology, dcLevelFromRoot, shadowDcs, preferredDC);
    LOG.debug("Choosing datanodes from DCs: {}, shadowDC: {}, preferredDC {}",
        dataCenters, shadowDcs, preferredDC);

    if (dataCenters.isEmpty()) {
      throw new SCMException("No candidate data centers available for EC pipeline. "
          + "All data centers may be shadow or excluded. usedNodes=" + usedNodes
          + ", excludedNodes=" + excludedNodes + ", nodesRequired=" + nodesRequired,
          SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
    }

    for (Node dc : dataCenters) {
      try {
        List<DatanodeDetails> dcNodes = healthyNodes.stream()
            .filter(n -> n.isDescendant(dc))
            .collect(Collectors.toList());
        Set<Node> usedRacks = getRacksForDC(usedNodes, dc);
        return chooseNodesAcrossRacks(nodesRequired, dcNodes, usedRacks);
      } catch (SCMException ex) {
        LOG.debug("Unable to find nodes under DataCenter: {}",
            dc.getNetworkFullPath(), ex);
      }
    }
    throw new SCMException(String.format("Unable to find datanodes under all DataCenters." +
        " usedNodes %s, excludedNodes %s, favoredNodes %s, nodesRequired %s," +
        " metadataSizeRequired %s, dataSizeRequired %s", usedNodes, excludedNodes,
        favoredNodes, nodesRequired, metadataSizeRequired, dataSizeRequired),
        SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
  }

  private Set<Node> getRacksForDC(List<DatanodeDetails> nodes, Node dc) {
    Set<Node> usedRacks = new HashSet<>();
    if (nodes != null) {
      for (DatanodeDetails node : nodes) {
        if (node != null && node.isDescendant(dc)) {
          Node rack = networkTopology.getAncestor(node, RACK_LEVEL_FROM_LEAF);
          if (rack != null) {
            usedRacks.add(rack);
          }
        }
      }
    }
    return usedRacks;
  }

  private List<DatanodeDetails> chooseNodesAcrossRacks(int nodesRequired,
      List<DatanodeDetails> candidates, Set<Node> usedRacks)
      throws SCMException {
    if (nodesRequired <= 0) {
      return Collections.emptyList();
    }
    if (candidates.size() < nodesRequired) {
      throw new SCMException("Not enough datanodes under DataCenter. " +
          "Required: " + nodesRequired + " Found: " + candidates.size(),
          SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
    }

    // Group candidates by rack for rack-level selection.
    Map<Node, List<DatanodeDetails>> rackToNodes = new HashMap<>();
    for (DatanodeDetails datanode : candidates) {
      Node rack = networkTopology.getAncestor(datanode, RACK_LEVEL_FROM_LEAF);
      if (rack != null) {
        rackToNodes.computeIfAbsent(rack, k -> new ArrayList<>()).add(datanode);
      }
    }
    if (getReplicationType().equals(ReplicationType.EC)) {
      // Ratis Pipeline has a limit on the number of pipelines per DN,
      // and a logic for balancing the number of pipelines per DN.
      // Here, we only rearrange the EC Pipeline to make the EC Pipeline more evenly distributed.
      for (List<DatanodeDetails> rackNodes : rackToNodes.values()) {
        Collections.shuffle(rackNodes, getRand());
      }
    }
    if (rackToNodes.isEmpty()) {
      throw new SCMException("No racks found under DataCenter.",
          SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
    }

    // Split racks into unused vs already-used to prefer new racks first.
    List<Node> racks = new ArrayList<>(rackToNodes.keySet());
    Collections.shuffle(racks);
    List<Node> unusedRacks = new ArrayList<>();
    List<Node> alreadyUsedRacks = new ArrayList<>();
    for (Node rack : racks) {
      if (usedRacks != null && usedRacks.contains(rack)) {
        alreadyUsedRacks.add(rack);
      } else {
        unusedRacks.add(rack);
      }
    }
    List<DatanodeDetails> result = new ArrayList<>(nodesRequired);
    Set<DatanodeDetails> selected = new HashSet<>();
    // Round-robin order: unused racks first, then already-used racks.
    List<Node> rackSelectionOrder = new ArrayList<>(racks.size());
    rackSelectionOrder.addAll(unusedRacks);
    rackSelectionOrder.addAll(alreadyUsedRacks);
    LOG.debug("Rack selection order: {}", rackSelectionOrder.stream()
        .map(Node::getNetworkFullPath).collect(Collectors.toList()));

    // First pass: one node per rack, prefer unused racks.
    addOnePerRack(unusedRacks, rackToNodes, result, selected, nodesRequired);
    addOnePerRack(alreadyUsedRacks, rackToNodes, result, selected, nodesRequired);
    // Then, round-robin across racks to fill remaining nodes.
    addNodesByRoundRobin(rackSelectionOrder, rackToNodes, result, selected, nodesRequired);
    if (result.size() < nodesRequired) {
      throw new SCMException("Unable to find enough datanodes under DataCenter.",
          SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
    }
    return result;
  }

  private void addNodesByRoundRobin(List<Node> racks,
      Map<Node, List<DatanodeDetails>> rackToNodes,
      List<DatanodeDetails> result, Set<DatanodeDetails> selected,
      int nodesRequired) {
    if (result.size() >= nodesRequired) {
      return;
    }
    // Track next candidate index per rack to avoid rescanning.
    Map<Node, Integer> nextIndex = new HashMap<>();
    boolean progress = true;
    while (progress && result.size() < nodesRequired) {
      progress = false;
      for (Node rack : racks) {
        if (result.size() >= nodesRequired) {
          break;
        }
        List<DatanodeDetails> nodes = rackToNodes.get(rack);
        int index = nextIndex.getOrDefault(rack, 0);
        // Skip already selected nodes on this rack.
        while (index < nodes.size() && selected.contains(nodes.get(index))) {
          index++;
        }
        if (index < nodes.size()) {
          DatanodeDetails datanode = nodes.get(index);
          if (selected.add(datanode)) {
            result.add(datanode);
            progress = true;
          }
          index++;
        }
        nextIndex.put(rack, index);
      }
    }
  }

  private void addOnePerRack(List<Node> racks,
      Map<Node, List<DatanodeDetails>> rackToNodes,
      List<DatanodeDetails> result, Set<DatanodeDetails> selected,
      int nodesRequired) {
    for (Node rack : racks) {
      if (result.size() >= nodesRequired) {
        break;
      }
      List<DatanodeDetails> nodes = rackToNodes.get(rack);
      for (DatanodeDetails datanode : nodes) {
        if (selected.add(datanode)) {
          result.add(datanode);
          break;
        }
      }
    }
  }
}
