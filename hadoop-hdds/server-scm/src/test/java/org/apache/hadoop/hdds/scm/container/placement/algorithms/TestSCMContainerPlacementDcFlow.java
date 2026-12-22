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

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.StorageTypeProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.MetadataStorageReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.StorageReportProto;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Test for {@link SCMContainerPlacementDcFlow}, with source data center dc0,
 * kept data center dc1 and target data center dc2.
 */
public class TestSCMContainerPlacementDcFlow {
  private static final long STORAGE_CAPACITY = 100L;
  private static final int NODE_PER_DATACENTER = 10;
  private static final int NODE_PER_RACK = 5;
  private static final int DATANODE_COUNT = 30;

  private NetworkTopology cluster;
  private OzoneConfiguration conf;
  private NodeManager nodeManager;
  private final List<DatanodeDetails> datanodes = new ArrayList<>();
  private SCMContainerPlacementDcFlow policy;
  private SCMContainerPlacementMetrics metrics;

  @BeforeEach
  public void setup() throws SCMException {
    metrics = SCMContainerPlacementMetrics.create();
    conf = new OzoneConfiguration();
    // We are using small units here
    conf.setStorageSize(OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN, 1, StorageUnit.BYTES);
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC, "dc0");
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC, "dc2");
    NodeSchemaManager.getInstance().init(new NodeSchema[] {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA},
        true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());

    nodeManager = mock(NodeManager.class);
    // 3 data centers, each has 2 racks of 5 datanodes
    for (int i = 0; i < DATANODE_COUNT; i++) {
      DatanodeDetails datanodeDetails = MockDatanodeDetails.createDatanodeDetails("node" + i,
          "/dc" + (i / NODE_PER_DATACENTER) + "/rack" + (i % NODE_PER_DATACENTER / NODE_PER_RACK));
      datanodes.add(datanodeDetails);
      cluster.add(datanodeDetails);
      DatanodeInfo datanodeInfo = new DatanodeInfo(datanodeDetails, NodeStatus.inServiceHealthy(),
          UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
      StorageReportProto storage = HddsTestUtils.createStorageReport(datanodeInfo.getID(),
          "/data1-" + datanodeInfo.getID(), STORAGE_CAPACITY, 0, 100L, StorageTypeProto.DISK);
      MetadataStorageReportProto metaStorage = HddsTestUtils.createMetadataStorageReport(
          "/metadata1-" + datanodeInfo.getID(), STORAGE_CAPACITY, 0, 100L, null);
      datanodeInfo.updateStorageReports(new ArrayList<>(Collections.singletonList(storage)));
      datanodeInfo.updateMetaDataStorageReports(new ArrayList<>(Collections.singletonList(metaStorage)));
      when(nodeManager.getNode(datanodeInfo.getID())).thenReturn(datanodeInfo);
    }
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy())).thenReturn(new ArrayList<>(datanodes));
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(cluster);
    when(nodeManager.hasAvailableSpace(any(DatanodeInfo.class))).thenReturn(true);

    policy = new SCMContainerPlacementDcFlow(nodeManager, conf, cluster, true, metrics);
  }

  @AfterEach
  public void teardown() {
    metrics.unRegister();
  }

  private List<DatanodeDetails> nodes(int... indexes) {
    return Arrays.stream(indexes).mapToObj(datanodes::get).collect(Collectors.toList());
  }

  private void assertChosenIn(String dataCenter, List<DatanodeDetails> excludedNodes, int nodesRequired)
      throws SCMException {
    List<DatanodeDetails> chosenNodes = policy.chooseDatanodes(excludedNodes, null, nodesRequired, 0, 15);
    assertEquals(nodesRequired, chosenNodes.size());
    for (DatanodeDetails chosen : chosenNodes) {
      assertTrue(cluster.getNode("/" + dataCenter).isAncestor(chosen), chosen + " should be in " + dataCenter);
    }
  }

  @Test
  public void requiresSourceAndTargetDataCenters() {
    OzoneConfiguration noTarget = new OzoneConfiguration(conf);
    noTarget.unset(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC);
    assertThrows(SCMException.class, () -> new SCMContainerPlacementDcFlow(nodeManager, noTarget, cluster, true,
        metrics));
  }

  /**
   * Chooses datanodes for the containers of the given distributions.
   * <pre>
   *   | ID |   DISTRIBUTION   |      EXPECTED     |
   *   | 1  |      dc0: 1      |   dc0: 1, dc2: 2  |
   *   | 2  |      dc1: 1      |   dc1: 3          |
   *   | 3  |      dc2: 1      |   dc2: 3          |
   *   | 4  |      dc0: 2      |   dc0: 2, dc2: 1  |
   *   | 5  |  dc0: 1, dc1: 1  |   dc0: 1, dc1: 1, dc2: 1 |
   *   | 6  |  dc0: 1, dc2: 1  |   dc0: 1, dc2: 2  |
   *   | 7  |      dc1: 2      |   dc1: 3          |
   *   | 8  |  dc1: 1, dc2: 1  |   dc1: 1, dc2: 2  |
   *   | 9  |      dc2: 2      |   dc2: 3          |
   *   | 10 |  dc0: 2, dc1: 1  |   dc0: 2, dc1: 1, dc2: 1 |
   * </pre>
   */
  @Test
  public void chooseNodeWithExcludedNodes() throws SCMException {
    assertChosenIn("dc2", nodes(0), 2);
    assertChosenIn("dc1", nodes(10), 2);
    assertChosenIn("dc2", nodes(20), 2);
    assertChosenIn("dc2", nodes(0, 1), 1);
    assertChosenIn("dc2", nodes(0, 10), 1);
    assertChosenIn("dc2", nodes(0, 20), 1);
    assertChosenIn("dc1", nodes(10, 11), 1);
    assertChosenIn("dc2", nodes(10, 20), 1);
    assertChosenIn("dc2", nodes(20, 21), 1);
    assertChosenIn("dc2", nodes(0, 1, 10), 1);
  }

  @Test
  public void fallsBackToDataCenterAwarePlacementWithoutTargetDataCenter() throws SCMException {
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC, "dc9");
    policy = new SCMContainerPlacementDcFlow(nodeManager, conf, cluster, true, metrics);

    assertChosenIn("dc0", nodes(0), 2);
    ContainerPlacementStatus stat = policy.validateContainerPlacement(nodes(0, 1, 20), 3);
    assertFalse(stat.isPolicySatisfied());
  }

  /**
   * Validates the placement of the replicas of the given distributions.
   * <pre>
   *   | ID |      DISTRIBUTION       |        EXPECTED       |
   *   | 1  | dc0: 3, dc1: 0, dc2: 0  |   Cluster rack check  |
   *   | 2  | dc0: 0, dc1: 3, dc2: 0  |   DC aware rack check |
   *   | 3  | dc0: 2, dc1: 1, dc2: 0  |   Cluster rack check  |
   *   | 4  | dc0: 2, dc1: 0, dc2: 1  |   Cluster rack check  |
   *   | 5  | dc0: 1, dc1: 1, dc2: 1  |   Cluster rack check  |
   * </pre>
   */
  @Test
  public void testValidateContainerPlacement() {
    // Test ID: 1, first 5 nodes are on the same rack
    ContainerPlacementStatus stat = policy.validateContainerPlacement(nodes(0, 1, 2), 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());
    stat = policy.validateContainerPlacement(nodes(0, 1, 5), 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // Test ID: 2
    stat = policy.validateContainerPlacement(nodes(10, 11, 12), 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());
    stat = policy.validateContainerPlacement(nodes(10, 11, 15), 3);
    assertTrue(stat.isPolicySatisfied());

    // Test ID: 3, 4 and 5
    assertTrue(policy.validateContainerPlacement(nodes(0, 1, 10), 3).isPolicySatisfied());
    assertTrue(policy.validateContainerPlacement(nodes(0, 1, 20), 3).isPolicySatisfied());
    assertTrue(policy.validateContainerPlacement(nodes(0, 10, 20), 3).isPolicySatisfied());

    // Pick single DN, expecting 1 replica. Policy is met.
    stat = policy.validateContainerPlacement(nodes(0), 1);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());
  }

  @Test
  public void testValidateContainerPlacementWithOutsideDatanodeDetails() {
    List<DatanodeDetails> sameRack = IntStream.of(0, 1, 2)
        .mapToObj(i -> toOutsideDatanodeDetails(datanodes.get(i))).collect(Collectors.toList());
    ContainerPlacementStatus stat = policy.validateContainerPlacement(sameRack, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    List<DatanodeDetails> acrossDataCenters = IntStream.of(0, 1, 20)
        .mapToObj(i -> toOutsideDatanodeDetails(datanodes.get(i))).collect(Collectors.toList());
    assertTrue(policy.validateContainerPlacement(acrossDataCenters, 3).isPolicySatisfied());

    stat = policy.validateContainerPlacement(Collections.singletonList(toOutsideDatanodeDetails(datanodes.get(0))), 3);
    assertFalse(stat.isPolicySatisfied());
    assertThat(stat.misReplicationCount()).isPositive();
  }

  /**
   * Outside DatanodeDetails don't have parent information.
   */
  private static DatanodeDetails toOutsideDatanodeDetails(DatanodeDetails datanodeDetails) {
    DatanodeDetails newDatanodeDetails = new DatanodeDetails(datanodeDetails);
    newDatanodeDetails.setParent(null);
    return newDatanodeDetails;
  }
}
