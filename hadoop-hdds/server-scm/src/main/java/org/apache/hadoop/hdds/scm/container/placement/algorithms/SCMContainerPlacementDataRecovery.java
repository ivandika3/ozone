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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Term:
 *  - DC Name: "dc0", "dc1".
 *  - DC Location: "/dc0", "/dc1".
 */
public class SCMContainerPlacementDataRecovery extends SCMContainerPlacementDataCenterAware {

  public static final Logger LOG =
      LoggerFactory.getLogger(SCMContainerPlacementDataRecovery.class);

  public static final int SOURCE_DC_HARD_TARGET = 2;
  public static final int HOST_DC_HARD_TARGET = 1;

  private DataCenterManager dataCenterManager;
  private Random random = new Random();

  /**
   * Constructs a Container Placement with rack awareness.
   *
   * @param nodeManager     Node Manager
   * @param conf            Configuration
   * @param networkTopology
   * @param fallback        Whether reducing constrains to choose a data node when
   *                        there is no node which satisfy all constrains.
   *                        Basically, false for open container placement, and true
   *                        for closed container placement.
   * @param metrics
   */
  public SCMContainerPlacementDataRecovery(
      NodeManager nodeManager,
      DataCenterManager dataCenterManager,
      ConfigurationSource conf,
      NetworkTopology networkTopology, boolean fallback,
      SCMContainerPlacementMetrics metrics) {
    super(nodeManager, conf, networkTopology, fallback, metrics);
    this.dataCenterManager = dataCenterManager;
  }

  @Override
  public boolean supportDR() {
    return true;
  }

  /**
   * For normal choosing without shadow.
   * 1. For sourceDC without hostDC, then fallback to policy in DataCenterAware.
   * 2. For sourceDC with hostDC, we always choose hostDc first. If there are
   *    nodes required left, we choose sourceDc.
   *
   * For choosing with shadow.
   * 1. Shadow only works when sourceDc has hostDc.
   * 2. When choosing node on either sourceDc or hostDc, as long as it's in shadow,
   *    we skip the choosing, and mark it as fulfilled.
   *
   */
  @Override
  public List<DatanodeDetails> chooseDatanodesInternal(
      List<DatanodeDetails> usedNodes,
      List<DatanodeDetails> excludedNodes,
      List<DatanodeDetails> favoredNodes, int nodesRequired,
      long metadataSizeRequired, long dataSizeRequired)
      throws SCMException {
    Map<String, Long> mapSizeRequired = new HashMap<>();
    mapSizeRequired.put(META_DATA_SIZE_REQUIRED, metadataSizeRequired);
    mapSizeRequired.put(DATA_SIZE_REQUIRED, dataSizeRequired);
    String preferredScope = ROOT;

    Node sourceDc = getSourceDc(usedNodes);
    List<Node> hostDcList = getHostDc(sourceDc);
    List<String> shadowDcList = getShadow();

    // If source Dc don't have Host Dc, we fall back to choose DN
    // all on Source DC.
    if (hostDcList.isEmpty()) {
      return super.chooseDatanodesInternal(usedNodes, excludedNodes, favoredNodes,
          nodesRequired, metadataSizeRequired, dataSizeRequired);
    }

    int srcHave = (int) usedNodes.stream()
        .filter(x -> x.isDescendant(sourceDc)).count();

    int hostHave = (int) usedNodes.stream()
        .filter(datanode -> hostDcList.stream().anyMatch(datanode::isDescendant)).count();

    int hostDcRequired = hostHave >= HOST_DC_HARD_TARGET ? 0 : HOST_DC_HARD_TARGET;
    int sourceDcRequired = nodesRequired - hostDcRequired;

    checkArgument(!usedNodes.isEmpty());
    checkArgument(nodesRequired > 0);
    getMetrics().incrDatanodeRequestCount(nodesRequired);

    // check hostDc

    List<DatanodeDetails> mutableFavoredNodes = favoredNodes;
    // sanity check of favoredNodes
    if (mutableFavoredNodes != null && excludedNodes != null) {
      mutableFavoredNodes = new ArrayList<>();
      mutableFavoredNodes.addAll(favoredNodes);
      mutableFavoredNodes.removeAll(excludedNodes);
    }
    int favoredNodeNum = mutableFavoredNodes == null ? 0 :
        mutableFavoredNodes.size();
    List<DatanodeDetails> chosenNodes = new ArrayList<>();
    List<DatanodeDetails> mutableUsedNodes = new ArrayList<>();
    mutableUsedNodes.addAll(usedNodes);
    List<DatanodeDetails> mutableExcludedNodes = new ArrayList<>();
    if (excludedNodes != null) {
      mutableExcludedNodes.addAll(excludedNodes);
    }
    DatanodeDetails hostDcChosen;
    int favorIndex = 0;

    if (hostDcRequired != 0) {
      // We need to choose a DN from hostDc.
      // But as long as one DC in hostDcList is in shadow, we skip this part,
      // because we are not sure if a replica exists on the shadow DC, we imagine
      // the missing replica is on it.

      boolean hostDcInShadow = hostDcList.stream().map(Node::getNetworkName).anyMatch(shadowDcList::contains);

      if (hostDcInShadow) {
        LOG.warn("One or more DCs in HostDC :" + hostDcList + " are in shadow state: "
            + shadowDcList + ", skip choosing datanode on hostDc.");
      } else {
        Collections.shuffle(hostDcList);
        preferredScope = hostDcList.get(0).getNetworkFullPath();
        LOG.debug("Choosing datanode in hostDC: " + preferredScope);
        hostDcChosen = chooseNode(mutableExcludedNodes, null,
            mutableUsedNodes, metadataSizeRequired, dataSizeRequired, preferredScope);
        chosenNodes.add(hostDcChosen);
        mutableUsedNodes.addAll(chosenNodes);
        mutableExcludedNodes.addAll(mutableUsedNodes);
      }
    }

    if (sourceDcRequired != 0) {
      preferredScope = sourceDc.getNetworkFullPath();
      return chooseNodes(mutableExcludedNodes, chosenNodes, mutableFavoredNodes,
          mutableUsedNodes, favorIndex, sourceDcRequired, mapSizeRequired, preferredScope);
    }
    return Arrays.asList(chosenNodes.toArray(new DatanodeDetails[0]));
  }

  @Override
  public ContainerPlacementStatus validateContainerPlacement(
      List<DatanodeDetails> datanodeDetailsList, int replicas) {
    List<DatanodeDetails> dns = toInsideDatanodeDetails(datanodeDetailsList);

    if (replicas == 1) {
      if (!datanodeDetailsList.isEmpty()) {
        return getValidPlacement();
      } else {
        return getInvalidPlacement();
      }
    }
    Node sourceDc = getSourceDc(dns);
    List<Node> hostDcList = getHostDc(sourceDc);
    List<String> hostDcNames = hostDcList.stream()
        .map(Node::getNetworkFullPath)
        .collect(Collectors.toList());
    List<String> shadowDcList = getShadow();

    int srcHave = (int) datanodeDetailsList.stream()
        .filter(x -> x.isDescendant(sourceDc)).count();

    int hostHave = (int) datanodeDetailsList.stream()
        .filter(datanode -> hostDcList.stream().anyMatch(datanode::isDescendant)).count();

    boolean hostDcInShadow = hostDcList.stream().map(Node::getNetworkName).anyMatch(shadowDcList::contains);

    String sourceDcPath = sourceDc != null ? sourceDc.getNetworkFullPath() : null;
    return new ContainerPlacementStatusDataRecovery(
        srcHave, hostHave, sourceDcPath, hostDcNames, hostDcInShadow);
  }

  /***
   *
   * <p>This override detects that gap and selects replicas from
   * source DC so that {@link #chooseDatanodesInternal} can place them in the
   * host DC.
   *
   *  this method is only invoked by
   * {@code MisReplicationHandler} for containers that are neither
   * under-replicated nor over-replicated — the total replica count equals
   * the replication factor, and source DC (the DC with the most replicas)
   * always has enough replicas to donate.
   */
  @Override
  public Set<ContainerReplica> replicasToCopyToFixMisreplication(
      Map<ContainerReplica, Boolean> replicas) {
    Set<ContainerReplica> copyReplicaSet =
        new HashSet<>(super.replicasToCopyToFixMisreplicationByRack(replicas));
    // selects replicas from source DC
    List<DatanodeDetails> dns = toInsideDatanodeDetails(
        replicas.keySet().stream()
            .map(ContainerReplica::getDatanodeDetails)
            .collect(Collectors.toList()));
    Node sourceDc = getSourceDc(dns);
    List<Node> hostDcList = getHostDc(sourceDc);
    // Only one DC or do not have host DC
    if (hostDcList.isEmpty()) {
      return copyReplicaSet;
    }
    // host in shadow
    List<String> shadowDcList = getShadow();
    boolean hostDcInShadow = hostDcList.stream()
        .map(Node::getNetworkName)
        .anyMatch(shadowDcList::contains);
    if (hostDcInShadow) {
      return copyReplicaSet;
    }

    long hostHave = dns.stream()
        .filter(dn -> hostDcList.stream().anyMatch(dn::isDescendant))
        .count();
    if (hostHave >= HOST_DC_HARD_TARGET) {
      return copyReplicaSet;
    }

    // MIS_REPLICATED implies current total replicas == required nodes (Container do not under/over-replicated).
    // Source DC holds the majority, so it can always donate `needed` replicas.
    int needed = HOST_DC_HARD_TARGET - (int) hostHave;
    long sourceDcCount = dns.stream()
        .filter(dn -> sourceDc != null && dn.isDescendant(sourceDc))
        .count();
    if (sourceDcCount < SOURCE_DC_HARD_TARGET) {
      LOG.warn("Source DC {} has only {} replicas, below "
              + "SOURCE_DC_HARD_TARGET {}. Container has compound "
              + "mis-replication (both source DC and host DC deficits). "
              + "Total replicas: {}.",
          sourceDc, sourceDcCount, SOURCE_DC_HARD_TARGET, dns.size());
    }
    if (sourceDcCount < needed) {
      LOG.warn("Source DC {} has only {} replicas, fewer than the {} needed "
              + "for host DC migration. This is unexpected for a "
              + "mis-replicated (non-under-replicated) container with {} "
              + "total replicas.",
          sourceDc, sourceDcCount, needed, dns.size());
    }

    // Select need replica from source DC
    replicas.entrySet().stream()
        .filter(Map.Entry::getValue)
        .map(Map.Entry::getKey)
        .filter(replica -> !copyReplicaSet.contains(replica))
        .filter(replica -> {
          DatanodeDetails insideDn =
              toInsideDatanodeDetails(replica.getDatanodeDetails());
          return sourceDc != null && insideDn.isDescendant(sourceDc);
        })
        .limit(needed)
        .forEach(copyReplicaSet::add);

    return copyReplicaSet;
  }

  private Node getSourceDc(List<DatanodeDetails> datanodeDetails) {
    return getPreferredDataCenter(datanodeDetails);
  }

  private List<Node> getHostDc(Node sourceDc) {
    if (sourceDc == null) {
      return Collections.emptyList();
    }
    String sourceDcName = sourceDc.getNetworkName();
    try {
      if (dataCenterManager.getHostMap().containsKey(sourceDcName)) {
        List<String> hostDcList = dataCenterManager.getHostMap().get(sourceDcName);
        return hostDcList.stream()
            .map(x -> getNetworkTopology().getNode("/" + x))
            .filter(Objects::nonNull)
            .collect(Collectors.toList());
      } else {
        return Collections.emptyList();
      }
    } catch (SCMException e) {
      LOG.warn("Failed to fetch HostMap from DataCenterManager, falling back to sourceDc: " + sourceDcName, e);
    }
    return Collections.emptyList();
  }

  private List<String> getShadow() {
    try {
      return dataCenterManager.getShadow();
    } catch (SCMException e) {
      LOG.warn("Failed to fetch Shadow from DataCenterManager, falling back to empty list.", e);
    }
    return Collections.emptyList();
  }

  /**
   * 1. Create DC -> # of used datanodes map
   * 2. Sort by datanodes and then by DC name
   * 3. If there is only 1 DC, return that DC
   * 4. Pick the DC with the largest used datanodes count
   *    (other DCs should have strictly less user DNs)
   * 5. If there are > 1 DCs with the largest used datanodes count,
   *    pick the top 2 and check the host map to decide
   */
  protected Node getPreferredDataCenter(List<DatanodeDetails> nodes) {
    if (nodes == null || nodes.isEmpty()) {
      return null;
    }
    Map<String, Integer> map = new HashMap<>();
    for (DatanodeDetails datanodeDetails: nodes) {
      Node dcNode = datanodeDetails.getAncestor(2);
      // Once we found a dn not exists in the NetworkTopology, we return null.
      if (dcNode == null) {
        return null;
      }
      String dc = dcNode.getNetworkName();
      map.putIfAbsent(dc, 0);
      map.put(dc, map.get(dc) + 1);
    }
    List<Map.Entry<String, Integer>> list = map.entrySet().stream()
        .sorted(Map.Entry.<String, Integer>comparingByValue()
            .thenComparing(Map.Entry.comparingByKey()))
        .collect(Collectors.toList());

    String dcName = null;
    if (list.size() == 1) {
      dcName = list.get(0).getKey();
    } else {
      String cand1 = list.get(list.size() - 1).getKey();
      String cand2 = list.get(list.size() - 2).getKey();
      if (map.get(cand1) > map.get(cand2)) {
        dcName = cand1;
      } else {
        // cand1 and cand2 are equal
        if (matchHost(cand1, cand2) && matchHost(cand2, cand1)) {
          dcName = random.nextBoolean() ? cand1 : cand2;
        } else if (matchHost(cand1, cand2)) {
          dcName = cand1;
        } else if (matchHost(cand2, cand1)) {
          dcName = cand2;
        } else {
          dcName = cand1;
        }
      }
    }
    return getNetworkTopology().getNode("/" + dcName);
  }

  private boolean matchHost(String srcDcName, String hostDcName) {
    try {
      if (dataCenterManager.getHostMap().containsKey(srcDcName)) {
        return dataCenterManager.getHostMap().get(srcDcName).contains(hostDcName);
      } else {
        return false;
      }
    } catch (SCMException e) {
      LOG.warn("Failed to match Host for srcDc: " + srcDcName + " and hostDc: "
          + hostDcName + ", falling back to false. ", e);
    }
    return false;
  }
}
