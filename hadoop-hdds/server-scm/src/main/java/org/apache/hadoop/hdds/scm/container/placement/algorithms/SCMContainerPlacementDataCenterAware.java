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

import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.DC_LEVEL_FROM_LEAF;
import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.getPreferredDcFromReplicas;

import com.google.common.annotations.VisibleForTesting;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetConstants;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Container placement policy that choose datanodes with network topology
 * awareness, together with the space to satisfy the size constraints.
 * <p>
 * This placement policy complies with the algorithm used in HDFS. With default
 * 3 replica, two replica will be on the same rack, the third one will on a
 * different rack.
 * <p>
 * This implementation applies to network topology like "/datacenter/rack/node".
 * Don't recommend to use this if the network topology has more layers.
 * <p>
 */
public class SCMContainerPlacementDataCenterAware
    extends SCMContainerPlacementRackAware {
  @VisibleForTesting
  public static final Logger LOG =
      LoggerFactory.getLogger(SCMContainerPlacementDataCenterAware.class);

  public static final int DC_REPLICA_HARD_TARGET = 3;

  private final NetworkTopology networkTopology;

  /**
   * Constructs a Container Placement with rack awareness.
   *
   * @param nodeManager Node Manager
   * @param conf Configuration
   * @param fallback Whether reducing constrains to choose a data node when
   *                 there is no node which satisfy all constrains.
   *                 Basically, false for open container placement, and true
   *                 for closed container placement.
   */
  public SCMContainerPlacementDataCenterAware(final NodeManager nodeManager,
      final ConfigurationSource conf, final NetworkTopology networkTopology,
      final boolean fallback, final SCMContainerPlacementMetrics metrics) {
    super(nodeManager, conf, networkTopology, fallback, metrics);
    this.networkTopology = networkTopology;
  }

  protected NetworkTopology getNetworkTopology() {
    return networkTopology;
  }

  /**
   * Called by SCM to choose datanodes.
   * There are two scenarios, one is choosing all nodes for a new pipeline.
   * Another is choosing node to meet replication requirement.
   * The datanodes are chosen with rack awareness under the preferred data
   * center, which is the data center hosting most of the used nodes (or the
   * excluded nodes if used nodes are not passed).
   *
   * @param usedNodes            - list of the datanodes to already chosen in the
   *                             pipeline.
   * @param excludedNodes        - list of the datanodes to exclude.
   * @param favoredNodes         - list of nodes preferred. This is a hint to the
   *                             allocator, whether the favored nodes will be used
   *                             depends on whether the nodes meets the allocator's
   *                             requirement.
   * @param nodesRequired        - number of datanodes required.
   * @param metadataSizeRequired - size required for Ratis metadata.
   * @param dataSizeRequired     - size required for the container.
   * @return List of datanodes.
   * @throws SCMException SCMException
   */
  @Override
  public List<DatanodeDetails> chooseDatanodesInternal(
      List<DatanodeDetails> usedNodes,
      List<DatanodeDetails> excludedNodes,
      List<DatanodeDetails> favoredNodes,
      int nodesRequired, long metadataSizeRequired, long dataSizeRequired)
      throws SCMException {
    final Node preferredDataCenter = usedNodesPassed(usedNodes)
        ? getPreferredDataCenter(usedNodes) : getPreferredDataCenter(excludedNodes);
    if (preferredDataCenter == null) {
      return chooseDatanodesInScope(NetConstants.ROOT, usedNodes, excludedNodes,
          favoredNodes, nodesRequired, metadataSizeRequired, dataSizeRequired);
    }
    if (excludedNodes != null) {
      excludedNodes = filterByDataCenter(excludedNodes, preferredDataCenter);
    }
    if (usedNodesPassed(usedNodes)) {
      usedNodes = filterByDataCenter(usedNodes, preferredDataCenter);
    }
    if (favoredNodes != null) {
      favoredNodes = filterByDataCenter(favoredNodes, preferredDataCenter);
    }
    return chooseDatanodesInScope(preferredDataCenter.getNetworkFullPath(),
        usedNodes, excludedNodes, favoredNodes, nodesRequired,
        metadataSizeRequired, dataSizeRequired);
  }

  private static List<DatanodeDetails> filterByDataCenter(
      List<DatanodeDetails> nodes, Node dataCenter) {
    return nodes.stream()
        .filter(node -> node.getAncestor(DC_LEVEL_FROM_LEAF) == dataCenter)
        .collect(Collectors.toList());
  }

  @Override
  public DatanodeDetails chooseNode(List<DatanodeDetails> healthyNodes) {
    return null;
  }

  @Override
  protected int getRequiredRackCount(int numReplicas, int excludedRackCount) {
    return REQUIRED_RACKS;
  }

  protected Node getPreferredDataCenter(List<DatanodeDetails> nodes) {
    return PlacementPolicyDataCenterAwareUtils
        .getPreferredDataCenterFromDns(nodes, getNetworkTopology());
  }

  /**
   * This default implementation handles rack aware policies and non rack
   * aware policies. If a future placement policy needs to check more than racks
   * to validate the policy (eg node groups, HDFS like upgrade domain) this
   * method should be overridden in the sub class.
   * This method requires that subclasses which implement rack aware policies
   * override the default method getRequiredRackCount and getNetworkTopology.
   * @param datanodeDetailsList List of datanodes holding a replica of the
   *                            container
   * @param replicas The expected number of replicas
   * @return ContainerPlacementStatus indicating if the placement policy is
   *         met or not. Not this only considers the rack count and not the
   *         number of replicas.
   */
  @Override
  public ContainerPlacementStatus validateContainerPlacement(
      List<DatanodeDetails> datanodeDetailsList, int replicas) {
    List<DatanodeDetails> dns = toInsideDatanodeDetails(datanodeDetailsList);
    int requiredRacks = getRequiredRackCount(replicas, 0);

    if (replicas == 1) {
      if (!datanodeDetailsList.isEmpty()) {
        return getValidPlacement();
      } else {
        return getInvalidPlacement();
      }
    }

    // We have a network topology so calculate if it is satisfied or not.
    int numRacks = 1;
    final int maxLevel = getNetworkTopology().getMaxLevel();
    Node preferredDataCenter = getDataCenterToValidate(dns);
    Node preferredScopeNode = preferredDataCenter == null ?
        getNetworkTopology().getNode(NetConstants.ROOT) : preferredDataCenter;
    // The leaf nodes are all at max level, so the number of nodes at
    // leafLevel - 1 is the rack count, choose the racks under the preferred
    // scope
    numRacks = (int) getNetworkTopology().getNodes(maxLevel - 1).stream()
        .filter(n -> n.isDescendant(preferredScopeNode))
        .distinct()
        .count();
    final long currentRackCount = dns.stream()
        .filter(d -> d.isDescendant(preferredScopeNode))
        .map(d -> getNetworkTopology().getAncestor(d, 1))
        .distinct()
        .count();
    final long dnsUnderScope = dns.stream()
        .filter(d -> d.isDescendant(preferredScopeNode))
        .distinct()
        .count();

    if (replicas < requiredRacks) {
      requiredRacks = replicas;
    }
    return new ContainerPlacementStatusWithScope(
        (int)currentRackCount, requiredRacks, numRacks,
        preferredScopeNode.getNetworkFullPath(), (int)dnsUnderScope, replicas);
  }

  /**
   * Returns the data center that all replicas are expected to be in when
   * validating the placement of the given replicas, or null to validate
   * the rack placement across the whole cluster.
   */
  protected Node getDataCenterToValidate(List<DatanodeDetails> dns) {
    return getPreferredDataCenter(dns);
  }

  protected List<DatanodeDetails> toInsideDatanodeDetails(
      List<DatanodeDetails> outsideDns) {
    return PlacementPolicyDataCenterAwareUtils.getDatanodeDetailsFromNetworkTopology(
        getNetworkTopology(), outsideDns, LOG);
  }

  protected DatanodeDetails toInsideDatanodeDetails(DatanodeDetails datanodeDetails) {
    return PlacementPolicyDataCenterAwareUtils.getDatanodeDetailsFromNetworkTopology(
        getNetworkTopology(), datanodeDetails, LOG);
  }

  /**
   * In addition to the rack-level copy plan from the base class, include
   * replicas located outside the preferred DC so that
   * MisReplicationHandler can migrate them into the preferred DC.
   */
  @Override
  public Set<ContainerReplica> replicasToCopyToFixMisreplication(
      Map<ContainerReplica, Boolean> replicas) {
    // Select the replica to migrate based on the rack where the replica is located
    Set<ContainerReplica> copyReplicaSet =
        new HashSet<>(super.replicasToCopyToFixMisreplicationByRack(replicas));
    // Select the replica to migrate based on the DC where the replica is located.
    // Include replicas located outside the preferred DC
    Node preferredDc = getPreferredDcFromReplicas(getNetworkTopology(), replicas.keySet(), LOG);
    PlacementPolicyDataCenterAwareUtils.addOutOfDcReplicasToCopySet(
        copyReplicaSet, replicas, preferredDc, this::getPlacementGroup);
    return copyReplicaSet;
  }
}
