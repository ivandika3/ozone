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

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC;
import static org.apache.hadoop.hdds.scm.net.NetConstants.PATH_SEPARATOR_STR;

import java.util.List;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeManager;

/**
 * Container placement policy that migrates containers from a source data
 * center to a target data center ("DC flow"), based on
 * {@link SCMContainerPlacementDataCenterAware}.
 * <p>
 * This policy is meant to be used once both the source and the target data
 * centers are part of the cluster, and the target data center must have
 * enough datanodes for replication. For example, if one replica is in the
 * source data center, two datanodes are needed in the target data center.
 * <p>
 * With source data center A, kept data center B and target data center C,
 * the expected results are as follows.
 * <p>
 * One node online, two nodes needed:
 * <pre>
 *   | Current node | Expected nodes | DC flow involved |
 *   |      A       |     A,C,C      |        true      |
 *   |      B       |     B,B,B      |        false     |
 *   |      C       |     C,C,C      |        true      |
 * </pre>
 * Two nodes online, one node needed:
 * <pre>
 *   | Current node | Expected nodes | DC flow involved |
 *   |     A,A      |     A,A,C      |        true      |
 *   |     A,B      |     A,B,C      |        true      |
 *   |     A,C      |     A,C,C      |        true      |
 *   |     B,B      |     B,B,B      |        false     |
 *   |     B,C      |     B,C,C      |        true      |
 *   |     C,C      |     C,C,C      |        true      |
 * </pre>
 * The rules are:
 * <ol>
 *   <li>If the current nodes involve either the source or the target data
 *   center, new replicas are placed in the target data center.</li>
 *   <li>Otherwise, new replicas are placed in the preferred data center of
 *   {@link SCMContainerPlacementDataCenterAware}.</li>
 * </ol>
 * When the source or the target data center is involved, the placement is
 * only validated against the racks of the whole cluster, so that replicas
 * spread over the source and the target data centers are not mis-replicated.
 * The Container Balancer moves the remaining replicas out of the source data
 * center.
 */
public final class SCMContainerPlacementDcFlow extends SCMContainerPlacementDataCenterAware {

  private final String sourceDataCenter;
  private final String targetDataCenter;

  /**
   * Constructs a Container Placement for migrating containers between data
   * centers.
   *
   * @param nodeManager Node Manager
   * @param conf Configuration
   * @param fallback Whether reducing constrains to choose a data node when
   *                 there is no node which satisfy all constrains.
   *                 Basically, false for open container placement, and true
   *                 for closed container placement.
   */
  public SCMContainerPlacementDcFlow(final NodeManager nodeManager,
      final ConfigurationSource conf, final NetworkTopology networkTopology,
      final boolean fallback, final SCMContainerPlacementMetrics metrics)
      throws SCMException {
    super(nodeManager, conf, networkTopology, fallback, metrics);
    sourceDataCenter = conf.getTrimmed(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC, "");
    targetDataCenter = conf.getTrimmed(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC, "");
    if (sourceDataCenter.isEmpty() || targetDataCenter.isEmpty()) {
      throw new SCMException("DC flow container placement requires both "
          + OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC + " and " + OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC
          + " to be configured.",
          SCMException.ResultCodes.FAILED_TO_INIT_CONTAINER_PLACEMENT_POLICY);
    }
  }

  public String getSourceDataCenter() {
    return sourceDataCenter;
  }

  public String getTargetDataCenter() {
    return targetDataCenter;
  }

  @Override
  protected Node getPreferredDataCenter(List<DatanodeDetails> nodes) {
    Node targetDataCenterNode = getDataCenterNode(targetDataCenter);
    if (targetDataCenterNode != null && involvesSourceOrTargetDataCenter(nodes)) {
      return targetDataCenterNode;
    }
    return super.getPreferredDataCenter(nodes);
  }

  @Override
  protected Node getDataCenterToValidate(List<DatanodeDetails> dns) {
    if (involvesSourceOrTargetDataCenter(dns)) {
      return null;
    }
    return super.getDataCenterToValidate(dns);
  }

  /**
   * @return true if the source and the target data centers are both in the
   * network topology and one of the given datanodes is in either of them.
   */
  private boolean involvesSourceOrTargetDataCenter(List<DatanodeDetails> dns) {
    Node sourceDataCenterNode = getDataCenterNode(sourceDataCenter);
    Node targetDataCenterNode = getDataCenterNode(targetDataCenter);
    if (dns == null || sourceDataCenterNode == null || targetDataCenterNode == null) {
      return false;
    }
    return dns.stream().anyMatch(dn ->
        PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter(dn, sourceDataCenterNode) ||
            PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter(dn, targetDataCenterNode));
  }

  /**
   * Resolves the data center node on every call, since a data center is
   * removed from the network topology when all its datanodes are removed.
   */
  private Node getDataCenterNode(String dataCenter) {
    return getNetworkTopology().getNode(PATH_SEPARATOR_STR + dataCenter);
  }
}
