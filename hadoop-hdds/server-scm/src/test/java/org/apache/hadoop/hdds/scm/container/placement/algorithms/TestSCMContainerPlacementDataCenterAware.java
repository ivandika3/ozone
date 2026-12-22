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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.DECOMMISSIONED;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeState.HEALTHY;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto.State.CLOSED;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.StorageTypeProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.MetadataStorageReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.StorageReportProto;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetConstants;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

/**
 * Test for the scm container rack aware placement.
 */
public class TestSCMContainerPlacementDataCenterAware {
  private NetworkTopology cluster;
  private OzoneConfiguration conf;
  private NodeManager nodeManager;
  private final List<DatanodeDetails> datanodes = new ArrayList<>();
  private final List<DatanodeInfo> dnInfos = new ArrayList<>();
  // policy with fallback capability
  private SCMContainerPlacementDataCenterAware policy;
  // policy prohibit fallback
  private SCMContainerPlacementDataCenterAware policyNoFallback;
  // node storage capacity
  private static final long STORAGE_CAPACITY = 100L;
  private SCMContainerPlacementMetrics metrics;
  private static final int NODE_PER_DATACENTER = 10;
  private static final int NODE_PER_RACK = 5;

  private static IntStream numDatanodes() {
    return IntStream.rangeClosed(3, 20);
  }

  private void setup(int datanodeCount) {
    //initialize network topology instance
    conf = new OzoneConfiguration();
    // We are using small units here
    conf.setStorageSize(OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN,
        1, StorageUnit.BYTES);
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());

    // build datanodes, and network topology
    String dc = "/dc";
    String rack = "/rack";
    String hostname = "node";
    for (int i = 0; i < datanodeCount; i++) {
      // Totally 3 racks, each has 5 datanodes
      DatanodeDetails datanodeDetails =
          MockDatanodeDetails.createDatanodeDetails(
              hostname + i, dc + (i / NODE_PER_DATACENTER) + rack +
                  (i % NODE_PER_DATACENTER / NODE_PER_RACK));
      datanodes.add(datanodeDetails);
      cluster.add(datanodeDetails);
      DatanodeInfo datanodeInfo = new DatanodeInfo(
          datanodeDetails, NodeStatus.inServiceHealthy(),
          UpgradeUtils.defaultVersionProto(),
          HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);

      StorageReportProto storage1 = HddsTestUtils.createStorageReport(
          datanodeInfo.getID(), "/data1-" + datanodeInfo.getID(),
          STORAGE_CAPACITY, 0, 100L, StorageTypeProto.DISK);
      MetadataStorageReportProto metaStorage1 =
          HddsTestUtils.createMetadataStorageReport(
              "/metadata1-" + datanodeInfo.getID(),
              STORAGE_CAPACITY, 0, 100L, null);
      datanodeInfo.updateStorageReports(
          new ArrayList<>(Arrays.asList(storage1)));
      datanodeInfo.updateMetaDataStorageReports(
          new ArrayList<>(Arrays.asList(metaStorage1)));

      dnInfos.add(datanodeInfo);
    }

    if (datanodeCount > 4) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + datanodes.get(2).getID(),
          STORAGE_CAPACITY, 90L, 10L, StorageTypeProto.DISK);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
      StorageReportProto storage3 = HddsTestUtils.createStorageReport(
          dnInfos.get(3).getID(),
          "/data1-" + dnInfos.get(3).getID(),
          STORAGE_CAPACITY, 80L, 20L, StorageTypeProto.DISK);
      dnInfos.get(3).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage3)));
      StorageReportProto storage4 = HddsTestUtils.createStorageReport(
          dnInfos.get(4).getID(),
          "/data1-" + dnInfos.get(4).getID(),
          STORAGE_CAPACITY, 70L, 30L, StorageTypeProto.DISK);
      dnInfos.get(4).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage4)));
    } else if (datanodeCount > 3) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + dnInfos.get(2).getID(),
          STORAGE_CAPACITY, 90L, 10L, StorageTypeProto.DISK);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
      StorageReportProto storage3 = HddsTestUtils.createStorageReport(
          dnInfos.get(3).getID(),
          "/data1-" + dnInfos.get(3).getID(),
          STORAGE_CAPACITY, 80L, 20L, StorageTypeProto.DISK);
      dnInfos.get(3).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage3)));
    } else if (datanodeCount > 2) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + dnInfos.get(2).getID(),
          STORAGE_CAPACITY, 84L, 16L, StorageTypeProto.DISK);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
    }

    // create mock node manager
    nodeManager = Mockito.mock(NodeManager.class);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(new ArrayList<>(datanodes));
    for (DatanodeInfo dn: dnInfos) {
      when(nodeManager.getNode(dn.getID()))
          .thenReturn(dn);
    }
    when(nodeManager.getClusterNetworkTopologyMap())
        .thenReturn(cluster);
    when(nodeManager.hasAvailableSpace(any(DatanodeInfo.class))).thenReturn(true);

    // create placement policy instances
    metrics = SCMContainerPlacementMetrics.create();
    policy = new SCMContainerPlacementDataCenterAware(
        nodeManager, conf, cluster, true, metrics);
    policyNoFallback = new SCMContainerPlacementDataCenterAware(
        nodeManager, conf, cluster, false, metrics);
  }

  @BeforeEach
  public void init() {
    metrics = SCMContainerPlacementMetrics.create();
  }

  @AfterEach
  public void teardown() {
    metrics.unRegister();
  }

//  @Unhealthy
  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeWithNoExcludedNodes(int datanodeCount) throws SCMException {
    // test choose new datanodes for new pipeline cases
    // 1 replica
    setup(datanodeCount);
    int nodeNum = 1;
    List<DatanodeDetails> datanodeDetails =
        policy.chooseDatanodes(null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());

    // 2 replicas
    nodeNum = 2;
    datanodeDetails = policy.chooseDatanodes(null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(1)) || (datanodeCount % NODE_PER_RACK == 1));

    //  3 replicas
    nodeNum = 3;
    datanodeDetails = policy.chooseDatanodes(null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    // requires at least 2 racks for following statement
    assumeTrue(datanodeCount > NODE_PER_RACK &&
        datanodeCount % NODE_PER_RACK > 1);
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(1)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(2)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(1),
        datanodeDetails.get(2)));

    //  4 replicas
    nodeNum = 4;
    datanodeDetails = policy.chooseDatanodes(null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    // requires at least 2 racks and enough datanodes for following statement
    assumeTrue(datanodeCount > NODE_PER_RACK + 1);
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(1)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(2)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(1),
        datanodeDetails.get(2)));
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeWithExcludedNodesInTwoDC(int datanodeCount) throws SCMException {
    // test choose new datanodes for under replicated pipeline
    // 3 replicas, two existing datanodes on same rack
    assumeTrue(datanodeCount > NODE_PER_DATACENTER);
    setup(datanodeCount);
    int nodeNum = 1;
    List<DatanodeDetails> excludedNodes = new ArrayList<>();

    excludedNodes.add(datanodes.get(0));
    excludedNodes.add(datanodes.get(1));
    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        excludedNodes, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(0)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(1)));

    // 3 replicas, one existing datanode
    nodeNum = 2;
    excludedNodes.clear();
    excludedNodes.add(datanodes.get(0));
    datanodeDetails = policy.chooseDatanodes(
        excludedNodes, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(
        datanodeDetails.get(0), excludedNodes.get(0)) ||
        cluster.isSameParent(datanodeDetails.get(0), excludedNodes.get(1)));

    // 3 replicas, two existing datanodes on different datacenter
    // The next datanode should be located on dc1
    nodeNum = 1;
    excludedNodes.clear();
    excludedNodes.add(datanodes.get(0));
    excludedNodes.add(datanodes.get(10));
    try {
      datanodeDetails = policy.chooseDatanodes(
          excludedNodes, null, nodeNum, 0, 15);
      Assertions.assertEquals(nodeNum, datanodeDetails.size());
      Assertions.assertTrue(datanodeDetails.get(0)
          .isDescendant(excludedNodes.get(1).getAncestor(2)));
      Assertions.assertTrue(cluster.isSameParent(
          datanodeDetails.get(0), excludedNodes.get(0)) ||
          cluster.isSameParent(datanodeDetails.get(0), excludedNodes.get(1)));
    } catch (SCMException e) {
      Assertions.assertEquals(11, (int) datanodeCount);
    }

    // 4 replicas, two existing datanodes on dc0, one existing on dc1
    // the next should be on dc0
    nodeNum = 1;
    excludedNodes.clear();
    excludedNodes.add(datanodes.get(0));
    excludedNodes.add(datanodes.get(1));
    excludedNodes.add(datanodes.get(10));
    try {
      datanodeDetails = policy.chooseDatanodes(
          excludedNodes, null, nodeNum, 0, 15);
      Assertions.assertEquals(nodeNum, datanodeDetails.size());
      Assertions.assertTrue(datanodeDetails.get(0)
          .isDescendant(excludedNodes.get(0).getAncestor(2)));
    } catch (SCMException e) {
      Assertions.assertEquals(11, (int) datanodeCount);
    }
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeWithUsedNodesInTwoDC(int datanodeCount) throws SCMException {
    // test choose new datanodes for under replicated pipeline
    // 3 replicas, two existing datanodes on same rack
    assumeTrue(datanodeCount > NODE_PER_DATACENTER);
    setup(datanodeCount);
    int nodeNum = 1;
    List<DatanodeDetails> usedNodes = new ArrayList<>();

    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(1));
    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        usedNodes.get(0)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        usedNodes.get(1)));

    // 3 replicas, one existing datanode
    nodeNum = 2;
    usedNodes.clear();
    usedNodes.add(datanodes.get(0));
    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(
        datanodeDetails.get(0), usedNodes.get(0)) ||
        cluster.isSameParent(datanodeDetails.get(0), usedNodes.get(1)));

    // 3 replicas, two existing datanodes on different datacenter
    // The next datanode should be located on dc1
    nodeNum = 1;
    usedNodes.clear();
    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(10));
    try {
      datanodeDetails = policy.chooseDatanodes(
          usedNodes, null, null, nodeNum, 0, 15);
      Assertions.assertEquals(nodeNum, datanodeDetails.size());
      Assertions.assertTrue(datanodeDetails.get(0)
          .isDescendant(usedNodes.get(1).getAncestor(2)));
      Assertions.assertTrue(cluster.isSameParent(
          datanodeDetails.get(0), usedNodes.get(0)) ||
          cluster.isSameParent(datanodeDetails.get(0), usedNodes.get(1)));
    } catch (SCMException e) {
      Assertions.assertEquals(11, (int) datanodeCount);
    }

    // 4 replicas, two existing datanodes on dc0, one existing on dc1
    // the next should be on dc0
    nodeNum = 1;
    usedNodes.clear();
    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(1));
    usedNodes.add(datanodes.get(10));
    try {
      datanodeDetails = policy.chooseDatanodes(
          usedNodes, null, nodeNum, 0, 15);
      Assertions.assertEquals(nodeNum, datanodeDetails.size());
      Assertions.assertTrue(datanodeDetails.get(0)
          .isDescendant(usedNodes.get(0).getAncestor(2)));
    } catch (SCMException e) {
      Assertions.assertEquals(11, (int) datanodeCount);
    }
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeWithExcludedNodesInOneDC(int datanodeCount) throws SCMException {
    // test choose new datanodes for under replicated pipeline
    // 3 replicas, two existing datanodes on same rack
    assumeTrue(datanodeCount > NODE_PER_RACK);
    setup(datanodeCount);
    int nodeNum = 1;
    List<DatanodeDetails> excludedNodes = new ArrayList<>();

    excludedNodes.add(datanodes.get(0));
    excludedNodes.add(datanodes.get(1));
    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        excludedNodes, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(0)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(1)));

    // 3 replicas, one existing datanode
    nodeNum = 2;
    excludedNodes.clear();
    excludedNodes.add(datanodes.get(0));
    datanodeDetails = policy.chooseDatanodes(
        excludedNodes, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(
        datanodeDetails.get(0), excludedNodes.get(0)) ||
        cluster.isSameParent(datanodeDetails.get(0), excludedNodes.get(1)));

    // 3 replicas, two existing datanodes on different rack
    nodeNum = 1;
    excludedNodes.clear();
    excludedNodes.add(datanodes.get(0));
    excludedNodes.add(datanodes.get(5));
    datanodeDetails = policy.chooseDatanodes(
        excludedNodes, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(
        datanodeDetails.get(0), excludedNodes.get(0)) ||
        cluster.isSameParent(datanodeDetails.get(0), excludedNodes.get(1)));
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeWithUsedNodesInOneDC(int datanodeCount) throws SCMException {
    // test choose new datanodes for under replicated pipeline
    // 3 replicas, two existing datanodes on same rack
    assumeTrue(datanodeCount > NODE_PER_RACK);
    setup(datanodeCount);
    int nodeNum = 1;
    List<DatanodeDetails> usedNodes = new ArrayList<>();

    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(1));
    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        usedNodes.get(0)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        usedNodes.get(1)));

    // 3 replicas, one existing datanode
    nodeNum = 2;
    usedNodes.clear();
    usedNodes.add(datanodes.get(0));
    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(
        datanodeDetails.get(0), usedNodes.get(0)) ||
        cluster.isSameParent(datanodeDetails.get(0), usedNodes.get(1)));

    // 3 replicas, two existing datanodes on different rack
    nodeNum = 1;
    usedNodes.clear();
    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(5));
    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(
        datanodeDetails.get(0), usedNodes.get(0)) ||
        cluster.isSameParent(datanodeDetails.get(0), usedNodes.get(1)));
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testSingleNodeRack(int datanodeCount) throws SCMException {
    // make sure there is a single node rack
    assumeTrue(datanodeCount % NODE_PER_RACK == 1 &&
        datanodeCount / NODE_PER_DATACENTER == 0);
    setup(datanodeCount);
    List<DatanodeDetails> excludeNodes = new ArrayList<>();
    excludeNodes.add(datanodes.get(datanodeCount - 1));
    excludeNodes.add(datanodes.get(0));
    List<DatanodeDetails> chooseDatanodes =
        policy.chooseDatanodes(excludeNodes, null, 1, 0, 0);
    Assertions.assertTrue(chooseDatanodes.size() == 1);
    // the selected node should be on the same rack as the second exclude node
    Assertions.assertTrue(
        cluster.isSameParent(chooseDatanodes.get(0), excludeNodes.get(1)));
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testFallback(int datanodeCount) throws SCMException {
    // 5 replicas. there are only 3 racks. policy with fallback should
    // allocate the 5th datanode though it will break the rack rule(first
    // 2 replicas on same rack, others on different racks).
    assumeTrue(datanodeCount > NODE_PER_RACK * 2 &&
        (datanodeCount % NODE_PER_RACK > 1) && datanodeCount <= 15);
    setup(datanodeCount);
    int nodeNum = 5;
    List<DatanodeDetails> datanodeDetails =
        policy.chooseDatanodes(null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(1)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(2)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(1),
        datanodeDetails.get(2)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(3)));
    Assertions.assertFalse(cluster.isSameParent(datanodeDetails.get(2),
        datanodeDetails.get(3)));

    // get metrics
    long totalRequest = metrics.getDatanodeRequestCount();
    long successCount = metrics.getDatanodeChooseSuccessCount();
    long tryCount = metrics.getDatanodeChooseAttemptCount();
    long compromiseCount = metrics.getDatanodeChooseFallbackCount();

    // verify metrics
    Assertions.assertEquals(totalRequest, nodeNum);
    Assertions.assertEquals(successCount, nodeNum);
    Assertions.assertTrue(tryCount > nodeNum);
    Assertions.assertTrue(compromiseCount >= 1);
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testNoFallback(int datanodeCount) throws SCMException {
    assumeTrue(datanodeCount > (NODE_PER_RACK * 2) &&
        (datanodeCount <= NODE_PER_RACK * 3));
    setup(datanodeCount);
    // 5 replicas. there are only 3 racks. policy prohibit fallback should fail.
    int nodeNum = 5;
    try {
      policyNoFallback.chooseDatanodes(null, null, nodeNum, 0, 15);
      Assertions.fail("Fallback prohibited, this call should fail");
    } catch (Exception e) {
      Assertions.assertEquals("SCMException", e.getClass().getSimpleName());
    }

    // get metrics
    long totalRequest = metrics.getDatanodeRequestCount();
    long successCount = metrics.getDatanodeChooseSuccessCount();
    long tryCount = metrics.getDatanodeChooseAttemptCount();
    long compromiseCount = metrics.getDatanodeChooseFallbackCount();

    Assertions.assertEquals(totalRequest, nodeNum);
    assertThat(successCount).as("Not enough success count").isGreaterThanOrEqualTo(1L);
    assertThat(tryCount).as("Not enough try count").isGreaterThanOrEqualTo(1L);
    Assertions.assertEquals(compromiseCount, 0);
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testNoInfiniteLoop(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    int nodeNum = 1;

    try {
      // request storage space larger than node capability
      policy.chooseDatanodes(null, null, nodeNum, STORAGE_CAPACITY + 0, 15);
      Assertions.fail("Storage requested exceeds capacity, this call should fail");
    } catch (Exception e) {
      Assertions.assertTrue(e.getClass().getSimpleName().equals("SCMException"));
    }

    // get metrics
    long totalRequest = metrics.getDatanodeRequestCount();
    long successCount = metrics.getDatanodeChooseSuccessCount();
    long tryCount = metrics.getDatanodeChooseAttemptCount();
    long compromiseCount = metrics.getDatanodeChooseFallbackCount();

    Assertions.assertEquals(totalRequest, nodeNum);
    Assertions.assertEquals(successCount, 0);
    assertThat(tryCount).as("Not enough try").isGreaterThanOrEqualTo(nodeNum);
    Assertions.assertEquals(compromiseCount, 0);
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testDatanodeWithDefaultNetworkLocation(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    String hostname = "node";
    List<DatanodeInfo> dnInfoList = new ArrayList<>();
    List<DatanodeDetails> dataList = new ArrayList<>();
    NetworkTopology clusterMap =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    for (int i = 0; i < 15; i++) {
      // Totally 3 racks, each has 5 datanodes
      DatanodeDetails dn = MockDatanodeDetails.createDatanodeDetails(
          hostname + i, "/default-dc/default-rack");
      DatanodeInfo dnInfo = new DatanodeInfo(
          dn, NodeStatus.inServiceHealthy(),
          UpgradeUtils.defaultVersionProto(),
          HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);

      StorageReportProto storage1 = HddsTestUtils.createStorageReport(
          dnInfo.getID(), "/data1-" + dnInfo.getID(),
          STORAGE_CAPACITY, 0, 100L, StorageTypeProto.DISK);
      MetadataStorageReportProto metaStorage1 =
          HddsTestUtils.createMetadataStorageReport(
              "/metadata1-" + dnInfo.getID(),
              STORAGE_CAPACITY, 0, 100L, null);
      dnInfo.updateStorageReports(
          new ArrayList<>(Arrays.asList(storage1)));
      dnInfo.updateMetaDataStorageReports(
          new ArrayList<>(Arrays.asList(metaStorage1)));

      dataList.add(dn);
      clusterMap.add(dn);
      dnInfoList.add(dnInfo);
    }
    Assertions.assertEquals(dataList.size(), StringUtils.countMatches(
        clusterMap.toString(), NetConstants.DEFAULT_RACK));
    for (DatanodeInfo dn: dnInfoList) {
      when(nodeManager.getNode(dn.getID()))
          .thenReturn(dn);
    }

    // choose nodes to host 3 replica
    int nodeNum = 3;
    SCMContainerPlacementRackAware newPolicy =
        new SCMContainerPlacementDataCenterAware(nodeManager, conf, clusterMap, true,
            metrics);
    List<DatanodeDetails> datanodeDetails =
        newPolicy.chooseDatanodes(null, null, nodeNum, 0, 15);
    Assertions.assertEquals(nodeNum, datanodeDetails.size());
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(1)));
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(0),
        datanodeDetails.get(2)));
    Assertions.assertTrue(cluster.isSameParent(datanodeDetails.get(1),
        datanodeDetails.get(2)));
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testvalidateContainerPlacement(int datanodeCount) {
    // Only run this test for the full set of DNs. 5 DNs per rack on 3 racks.
    assumeTrue(datanodeCount == 15);
    setup(datanodeCount);
    List<DatanodeDetails> dns = new ArrayList<>();
    // First 5 node are on the same rack
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    dns.add(datanodes.get(2));
    ContainerPlacementStatus stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertFalse(stat.isPolicySatisfied());
    Assertions.assertEquals(1, stat.misReplicationCount());

    // Pick a new list which spans 2 racks
    dns = new ArrayList<>();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    dns.add(datanodes.get(5)); // This is on second rack
    stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertTrue(stat.isPolicySatisfied());
    Assertions.assertEquals(0, stat.misReplicationCount());

    // Pick single DN, expecting 3 replica. Policy is not met.
    dns = new ArrayList<>();
    dns.add(datanodes.get(0));
    stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertFalse(stat.isPolicySatisfied());
    Assertions.assertEquals(2, stat.misReplicationCount());

    // Pick single DN, expecting 1 replica. Policy is met.
    dns = new ArrayList<>();
    dns.add(datanodes.get(0));
    stat = policy.validateContainerPlacement(dns, 1);
    Assertions.assertTrue(stat.isPolicySatisfied());
    Assertions.assertEquals(0, stat.misReplicationCount());
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testValidateContainerPlacementWithOutsideDatanodeDetails(int datanodeCount) {
    // Only run this test for the full set of DNs. 5 DNs per rack on 3 racks.
    assumeTrue(datanodeCount == 15);
    setup(datanodeCount);
    List<DatanodeDetails> dns = new ArrayList<>();
    // First 5 node are on the same rack
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(1)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(2)));
    ContainerPlacementStatus stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertFalse(stat.isPolicySatisfied());
    Assertions.assertEquals(1, stat.misReplicationCount());

    // Pick a new list which spans 2 racks
    dns = new ArrayList<>();
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(1)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(5))); // Second rack
    stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertTrue(stat.isPolicySatisfied());
    Assertions.assertEquals(0, stat.misReplicationCount());

    // Pick single DN, expecting 3 replica. Policy is not met.
    dns = new ArrayList<>();
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertFalse(stat.isPolicySatisfied());
    Assertions.assertEquals(2, stat.misReplicationCount());

    // Pick single DN, expecting 1 replica. Policy is met.
    dns = new ArrayList<>();
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    stat = policy.validateContainerPlacement(dns, 1);
    Assertions.assertTrue(stat.isPolicySatisfied());
    Assertions.assertEquals(0, stat.misReplicationCount());
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testvalidateContainerPlacementSingleRackCluster(int datanodeCount) {
    assumeTrue(datanodeCount == 5);

    setup(datanodeCount);
    // All nodes are on the same rack in this test, and the cluster only has
    // one rack.
    List<DatanodeDetails> dns = new ArrayList<>();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    dns.add(datanodes.get(2));
    ContainerPlacementStatus stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertTrue(stat.isPolicySatisfied());
    Assertions.assertEquals(0, stat.misReplicationCount());

    // Single DN - policy met as cluster only has one rack.
    dns = new ArrayList<>();
    dns.add(datanodes.get(0));
    stat = policy.validateContainerPlacement(dns, 3);
    Assertions.assertFalse(stat.isPolicySatisfied());
    Assertions.assertEquals(2, stat.misReplicationCount());

    // Single DN - only 1 replica expected
    dns = new ArrayList<>();
    dns.add(datanodes.get(0));
    stat = policy.validateContainerPlacement(dns, 1);
    Assertions.assertTrue(stat.isPolicySatisfied());
    Assertions.assertEquals(0, stat.misReplicationCount());
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testOutOfServiceNodesNotSelected(int datanodeCount) {
    setup(datanodeCount);
    // Set all the nodes to out of service
    for (DatanodeInfo dn : dnInfos) {
      dn.setNodeStatus(NodeStatus.valueOf(DECOMMISSIONED, HEALTHY));
    }

    for (int i = 0; i < 10; i++) {
      // Set a random DN to in_service and ensure it is always picked
      int index = new Random().nextInt(dnInfos.size());
      dnInfos.get(index).setNodeStatus(NodeStatus.inServiceHealthy());
      try {
        List<DatanodeDetails> datanodeDetails =
            policy.chooseDatanodes(null, null, 1, 0, 0);
        Assertions.assertEquals(dnInfos.get(index), datanodeDetails.get(0));
      } catch (SCMException e) {
        // If we get SCMException: No satisfied datanode to meet the ... this is
        // ok, as there is only 1 IN_SERVICE node and with the retry logic we
        // may never find it.
      }
      dnInfos.get(index).setNodeStatus(NodeStatus.valueOf(DECOMMISSIONED, HEALTHY));
    }
  }

  /**
   * Outside DatanodeDetails don't have parent information.
   * @return list of outside datanode details.
   */
  private DatanodeDetails toOutsideDatanodeDetails(
      DatanodeDetails datanodeDetails) {
    DatanodeDetails newDatanodeDetails = new DatanodeDetails(datanodeDetails);
    newDatanodeDetails.setParent(null);
    return newDatanodeDetails;
  }

  /**
   * Replicas split across two DCs (2 in dc0, 1 in dc1).
   * The method should return the replica outside the preferred DC (dc0).
   */
  @Test
  public void testReplicasToCopyToFixMisreplicationAcrossDCs() {
    setup(20);
    // datanodes[0..9] are in dc0, datanodes[10..19] are in dc1
    // Place 2 replicas in dc0, 1 in dc1
    DatanodeDetails dn0 = datanodes.get(0);  // dc0/rack0
    DatanodeDetails dn5 = datanodes.get(5);  // dc0/rack1
    DatanodeDetails dn10 = datanodes.get(10); // dc1/rack0

    List<DatanodeDetails> datanodeDetails =  Arrays.asList(dn0, dn5, dn10);
    List<ContainerReplica> replicas =
        HddsTestUtils.getReplicasWithReplicaIndex(ContainerID.valueOf(1),
            CLOSED, 0, 0, 0, datanodeDetails);
    Map<ContainerReplica, Boolean> replicaMap = replicas.stream()
        .collect(Collectors.toMap(Function.identity(), r -> true));

    Set<ContainerReplica> toCopy =
        policy.replicasToCopyToFixMisreplication(replicaMap);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(datanodeDetails, 3);
    assertFalse(stat.isPolicySatisfied());

    Assertions.assertEquals(1, toCopy.size());
    ContainerReplica copiedReplica = toCopy.iterator().next();
    Assertions.assertEquals(dn10, copiedReplica.getDatanodeDetails());
  }

  /**
   * All replicas in the same DC but on only one rack.
   * DC-level placement is fine, so it should fall back to rack-level logic
   * and return a replica to be copied to a different rack.
   */
  @Test
  public void testReplicasToCopyToFixMisreplicationSameDCSameRack() {
    setup(20);
    // datanodes[0..4] are in dc0/rack0
    DatanodeDetails dn0 = datanodes.get(0);
    DatanodeDetails dn1 = datanodes.get(1);
    DatanodeDetails dn2 = datanodes.get(2);

    List<DatanodeDetails> datanodeDetails = Arrays.asList(dn0, dn1, dn2);
    List<ContainerReplica> replicas =
        HddsTestUtils.getReplicasWithReplicaIndex(ContainerID.valueOf(1),
            CLOSED, 0, 0, 0, Arrays.asList(dn0, dn1, dn2));
    Map<ContainerReplica, Boolean> replicaMap = replicas.stream()
        .collect(Collectors.toMap(Function.identity(), r -> true));
    Set<ContainerReplica> toCopy =
        policy.replicasToCopyToFixMisreplication(replicaMap);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(datanodeDetails, 3);
    assertFalse(stat.isPolicySatisfied());

    // All 3 on 1 rack, REQUIRED_RACKS=2, maxPerRack=2, so 1 needs copying
    Assertions.assertEquals(1, toCopy.size());
  }

  /**
   * All replicas in the same DC across 2 racks - no mis-replication.
   * Should return an empty set.
   */
  @Test
  public void testReplicasToCopyNoMisreplicationSameDC() {
    setup(20);
    // dn0, dn1 in dc0/rack0; dn5 in dc0/rack1
    DatanodeDetails dn0 = datanodes.get(0);
    DatanodeDetails dn1 = datanodes.get(1);
    DatanodeDetails dn5 = datanodes.get(5);

    List<DatanodeDetails> datanodeDetails = Arrays.asList(dn0, dn1, dn5);
    List<ContainerReplica> replicas =
        HddsTestUtils.getReplicasWithReplicaIndex(ContainerID.valueOf(1),
            CLOSED, 0, 0, 0, Arrays.asList(dn0, dn1, dn5));
    Map<ContainerReplica, Boolean> replicaMap = replicas.stream()
        .collect(Collectors.toMap(Function.identity(), r -> true));
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(datanodeDetails, 3);

    assertTrue(stat.isPolicySatisfied());
    Set<ContainerReplica> toCopy =
        policy.replicasToCopyToFixMisreplication(replicaMap);
    Assertions.assertEquals(0, toCopy.size());
  }

  /**
   * When the outside-DC replica is not copyable, it should not be returned.
   * Falls back to rack-level logic which finds no rack-level issue.
   */
  @Test
  public void testReplicasToCopyOutsideDCNotCopyable() {
    setup(20);
    DatanodeDetails dn0 = datanodes.get(0);   // dc0/rack0
    DatanodeDetails dn5 = datanodes.get(5);   // dc0/rack1
    DatanodeDetails dn10 = datanodes.get(10);  // dc1/rack0

    List<DatanodeDetails> datanodeDetails = Arrays.asList(dn0, dn5, dn10);
    List<ContainerReplica> replicas =
        HddsTestUtils.getReplicasWithReplicaIndex(ContainerID.valueOf(1),
            CLOSED, 0, 0, 0, Arrays.asList(dn0, dn5, dn10));
    Map<ContainerReplica, Boolean> replicaMap = new HashMap<>();
    for (ContainerReplica r : replicas) {
      // Mark dn10 (outside DC) as not copyable
      replicaMap.put(r, !r.getDatanodeDetails().equals(dn10));
    }

    Set<ContainerReplica> toCopy =
        policy.replicasToCopyToFixMisreplication(replicaMap);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(datanodeDetails, 3);

    assertFalse(stat.isPolicySatisfied());

    // Outside-DC replica is not copyable, falls back to rack-level.
    // dc0 replicas are on 2 racks - no rack-level mis-replication.
    Assertions.assertEquals(0, toCopy.size());
  }
}
