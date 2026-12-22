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

import java.util.List;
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
 * The PipelinePlacementPolicy for DC aware topology.
 * The topology rule is as follows:
 *   1. LEAF level is datanode.
 *   2. The parent level of LEAF level is RACK level
 *   3. The parent level of RACK level is DATACENTER level
 *   4. The top level is root.
 * The DataCenter level is always (networkTopology.maxLevel - 2).
 */
public class PipelinePlacementDataCenterAware extends PipelinePlacementPolicy {

  private final NetworkTopology networkTopology;
  private final int dcLevel;
  private final DataCenterManager dataCenterManager;

  /**
   * Constructs a pipeline placement with considering network topology,
   * load balancing and rack awareness.
   *
   * @param nodeManager  NodeManager
   * @param stateManager PipelineStateManagerImpl
   * @param conf         Configuration
   */
  public PipelinePlacementDataCenterAware(
      NodeManager nodeManager,
      PipelineStateManager stateManager,
      DataCenterManager dataCenterManager,
      ConfigurationSource conf,
      ReplicationType replicationType) {
    super(nodeManager, stateManager, conf, replicationType);
    this.networkTopology = nodeManager.getClusterNetworkTopologyMap();

    // Check the prerequisites
    PlacementPolicyDataCenterAwareUtils.checkDataCenter(
        networkTopology, getClass().getSimpleName());

    this.dcLevel =
        PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(networkTopology);
    this.dataCenterManager = dataCenterManager;
    networkTopology.getNodes(dcLevel);
  }

  /**
   * Pipeline placement choose datanodes to join the pipeline.
   *
   * @param excludedNodes        - excluded nodes
   * @param favoredNodes         - list of nodes preferred.
   * @param nodesRequired        - number of datanodes required.
   * @param metadataSizeRequired - size required for Ratis metadata.
   * @param dataSizeRequired     - size required for the container.
   * @param drEnabled            - whether to apply the pipeline limit of the DR-enabled pipelines.
   * @return a list of chosen datanodeDetails
   * @throws SCMException when chosen nodes are not enough in numbers
   */
  @Override
  protected List<DatanodeDetails> chooseDatanodesInternal(
      List<DatanodeDetails> usedNodes, List<DatanodeDetails> excludedNodes,
      List<DatanodeDetails> favoredNodes,
      int nodesRequired, long metadataSizeRequired, long dataSizeRequired, boolean drEnabled)
      throws SCMException {
    List<DatanodeDetails> healthyNodes = filterViableNodes(excludedNodes,
        usedNodes, nodesRequired, metadataSizeRequired, dataSizeRequired, drEnabled);
    List<DatanodeDetails> result = null;
    List<String> shadowDcs =
        PlacementPolicyDataCenterAwareUtils.getShadowDataCenters(
            dataCenterManager);
    List<Node> dataCenters =
        PlacementPolicyDataCenterAwareUtils.getCandidateDataCenters(
            networkTopology, dcLevel, shadowDcs, null);
    LOG.debug("Choosing datanodes from DCs: {}, shadowDC: {}",
        dataCenters, shadowDcs);
    for (Node node: dataCenters) {
      try {
        result = this.getResultSet(nodesRequired,
            healthyNodes.stream().filter(n -> n.isDescendant(node)).collect(
            Collectors.toList()));
        if (result != null) {
          break;
        }
      } catch (SCMException ex) {
        LOG.debug("Unable to find nodes under DataCenter: {}",
            node.getNetworkFullPath(), ex);
      }
    }
    if (result == null) {
      throw new SCMException("Unable to find datanodes under all DataCenters.",
          SCMException.ResultCodes.FAILED_TO_FIND_SUITABLE_NODE);
    }
    return result;
  }
}
