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

package org.apache.hadoop.hdds.scm;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility methods for Ozone data center aware placement policy.
 */
public final class PlacementPolicyDataCenterAwareUtils {
  private static final Logger LOG =
      LoggerFactory.getLogger(PlacementPolicyDataCenterAwareUtils.class);
  public static final int MIN_DC_TOPOLOGY_LEVEL = 4;
  public static final int DC_LEVEL_FROM_LEAF = 2;
  public static final int RACK_LEVEL_FROM_LEAF = 1;

  private PlacementPolicyDataCenterAwareUtils() {
  }

  public static void validateDataCenterTopology(NetworkTopology networkTopology, String policyName) {
    int maxLevel = networkTopology.getMaxLevel();
    if (maxLevel < MIN_DC_TOPOLOGY_LEVEL) {
      String message = String.format(
          "NetworkTopology level not correct for %s. " +
              "Need at least %d levels (root/dc/rack/node), but found %d.",
          policyName, MIN_DC_TOPOLOGY_LEVEL, maxLevel);
      LOG.error(message);
      throw new RuntimeException(message);
    }
  }

  /**
   * Returns the data center level counted from ROOT (level 1).
   * E.g. for a 4-level topology /dc/rack/node, returns 2.
   */
  public static int getDataCenterLevel(NetworkTopology networkTopology) {
    return networkTopology.getMaxLevel() - DC_LEVEL_FROM_LEAF;
  }

  /**
   * Validates the minimum topology depth and returns the data center level.
   */
  public static int getDataCenterLevel(NetworkTopology networkTopology, String policyName) {
    validateDataCenterTopology(networkTopology, policyName);
    return getDataCenterLevel(networkTopology);
  }

  public static List<String> getShadowDataCenters(DataCenterManager dataCenterManager)
      throws SCMException {
    if (dataCenterManager == null) {
      return Collections.emptyList();
    }
    List<String> shadow = dataCenterManager.getShadow();
    return shadow == null ? Collections.emptyList() : shadow;
  }

  /**
   * Returns candidate data centers for pipeline placement.
   * Rules for returned list:
   * 1) Start from all DC nodes at {@code dcLevel} in randomized order.
   * 2) Exclude all DCs listed in {@code shadowDataCenters}.
   * 3) If {@code preferredDataCenter} is not shadow and present in candidates,
   *    move it to the first position while preserving order of others.
   */
  public static List<Node> getCandidateDataCenters(NetworkTopology networkTopology,
      int dcLevel, List<String> shadowDataCenters, Node preferredDataCenter) {
    List<Node> dataCenters = new ArrayList<>(networkTopology.getNodes(dcLevel));
    Collections.shuffle(dataCenters);
    List<Node> candidates;
    if (shadowDataCenters == null || shadowDataCenters.isEmpty()) {
      candidates = dataCenters;
    } else {
      candidates = dataCenters.stream()
          .filter(dc -> !shadowDataCenters.contains(dc.getNetworkName()))
          .collect(Collectors.toList());
    }
    if (preferredDataCenter == null
        || (shadowDataCenters != null
        && shadowDataCenters.contains(preferredDataCenter.getNetworkName()))) {
      return candidates;
    }
    List<Node> orderedCandidates = new ArrayList<>(candidates.size());
    if (candidates.remove(preferredDataCenter)) {
      orderedCandidates.add(preferredDataCenter);
    }
    orderedCandidates.addAll(candidates);
    return orderedCandidates;
  }

  public static boolean isNodeInDataCenter(DatanodeDetails datanode, Node dataCenterNode) {
    if (datanode == null || dataCenterNode == null) {
      return false;
    }
    if (datanode.isDescendant(dataCenterNode)) {
      return true;
    }
    String dcPath = dataCenterNode.getNetworkFullPath();
    String nodeLocation = datanode.getNetworkLocation();
    if (dcPath == null || nodeLocation == null) {
      return false;
    }
    return nodeLocation.equals(dcPath) || nodeLocation.startsWith(dcPath + "/");
  }

  public static boolean matchLocality(Node checkNode, Pipeline pipeline) {
    if (pipeline == null || checkNode == null) {
      return false;
    }
    for (DatanodeDetails datanodeDetails : pipeline.getNodes()) {
      if (!datanodeDetails.isDescendant(checkNode)) {
        return false;
      }
    }
    return true;
  }

  public static Node resolveDataCenterFromNetworkLocation(String networkLocation,
      NetworkTopology networkTopology, int dcLevelFromRoot) {
    if (networkLocation == null || !networkLocation.startsWith("/")
        || networkTopology == null
        || dcLevelFromRoot < MIN_DC_TOPOLOGY_LEVEL - DC_LEVEL_FROM_LEAF) {
      return null;
    }
    Node scope;
    try {
      String currentScope = networkLocation;
      while (networkTopology.getNode(currentScope) == null) {
        int lastSlashIndex = currentScope.lastIndexOf("/");
        if (lastSlashIndex <= 0) {
          currentScope = "/";
          break;
        }
        currentScope = currentScope.substring(0, lastSlashIndex);
      }
      scope = networkTopology.getNode(currentScope);
    } catch (Exception e) {
      LOG.debug("Failed to resolve check scope for {}", networkLocation, e);
      scope = networkTopology.getNode("/");
    }
    while (scope != null && scope.getLevel() > dcLevelFromRoot) {
      scope = networkTopology.getAncestor(scope, 1);
    }
    if (scope == null || scope.getLevel() != dcLevelFromRoot) {
      return null;
    }
    return scope;
  }

  /**
   * Based on the provided Datanodes, the DC with the most Datanodes is selected as the preferred DC.
   */
  public static Node getPreferredDataCenterFromDns(List<DatanodeDetails> nodes, NetworkTopology networkTopology) {
    if (nodes == null || nodes.isEmpty()) {
      return null;
    }
    Map<String, Integer> map = new HashMap<>();
    for (DatanodeDetails datanodeDetails: nodes) {
      Node dcNode = datanodeDetails.getAncestor(DC_LEVEL_FROM_LEAF);
      // Once we found a dn not exists in the NetworkTopology, we return null.
      if (dcNode == null) {
        return null;
      }
      String dc = dcNode.getNetworkFullPath();
      map.putIfAbsent(dc, 0);
      map.put(dc, map.get(dc) + 1);
    }
    List<Map.Entry<String, Integer>> list = map.entrySet().stream()
        .sorted(Map.Entry.<String, Integer>comparingByValue()
            .thenComparing(Map.Entry.comparingByKey()))
        .collect(Collectors.toList());
    return networkTopology.getNode(list.get(list.size() - 1).getKey());
  }

  public static List<DatanodeDetails> getDatanodeDetailsFromNetworkTopology(
      NetworkTopology networkTopology, List<DatanodeDetails> outsideDns,
      Logger log) {
    List<DatanodeDetails> insideDatanodeDetails = new ArrayList<>();
    for (DatanodeDetails datanodeDetails : outsideDns) {
      insideDatanodeDetails.add(
          getDatanodeDetailsFromNetworkTopology(networkTopology, datanodeDetails, log));
    }
    return insideDatanodeDetails;
  }

  public static DatanodeDetails getDatanodeDetailsFromNetworkTopology(
      NetworkTopology networkTopology, DatanodeDetails datanodeDetails,
      Logger log) {
    DatanodeDetails foundNode = (DatanodeDetails) networkTopology
        .getNode(datanodeDetails.getNetworkFullPath());
    if (foundNode != null) {
      return foundNode;
    } else {
      log.error("Can not found corresponding node in NetworkTopology "
          + "for node {}, using original DatanodeDetails", datanodeDetails);
      return datanodeDetails;
    }
  }

  public static boolean isUnderPreferredDc(Node placementGroup, Node preferredDc) {
    if (preferredDc == null || placementGroup == null) {
      return false;
    }
    return placementGroup.isDescendant(preferredDc);
  }

  public static Node getPreferredDcFromReplicas(
      NetworkTopology networkTopology,
      Set<ContainerReplica> replicas, Logger log) {
    List<DatanodeDetails> dns = replicas.stream()
        .map(ContainerReplica::getDatanodeDetails)
        .collect(Collectors.toList());
    dns = getDatanodeDetailsFromNetworkTopology(networkTopology, dns, log);
    return getPreferredDataCenterFromDns(dns, networkTopology);
  }

  public static void addOutOfDcReplicasToCopySet(
      Set<ContainerReplica> copySet, Map<ContainerReplica, Boolean> replicas,
      Node preferredDc, Function<DatanodeDetails, Node> placementGroupFn) {
    if (preferredDc == null) {
      return;
    }
    replicas.entrySet().stream()
        .filter(Map.Entry::getValue)
        .map(Map.Entry::getKey)
        .filter(replica -> {
          Node rack = placementGroupFn.apply(replica.getDatanodeDetails());
          return rack != null && !rack.isDescendant(preferredDc);
        })
        .forEach(copySet::add);
  }
}
