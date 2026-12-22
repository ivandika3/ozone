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

import static org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto.State.CLOSED;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.StorageTypeProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.MetadataStorageReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.StorageReportProto;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.ContainerReplicaInfo;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.ozone.ClientVersion;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

/**
 * Test of the scm container placement for Data Recovery.
 */
public class TestSCMContainerPlacementDataRecovery {
  private NetworkTopology cluster;
  private OzoneConfiguration conf;
  private NodeManager nodeManager;
  private DataCenterManager dataCenterManager;
  private final List<DatanodeDetails> datanodes = new ArrayList<>();
  private final List<DatanodeInfo> dnInfos = new ArrayList<>();
  // policy with fallback capability
  private SCMContainerPlacementDataRecovery policy;
  // policy prohibit fallback
  private SCMContainerPlacementDataRecovery policyNoFallback;
  // node storage capacity
  private static final long STORAGE_CAPACITY = 100L;
  private SCMContainerPlacementMetrics metrics;
  private static final int NODE_PER_DATACENTER = 5;
  private static final int NODE_PER_RACK = 2;

  private static IntStream numDatanodes() {
    return IntStream.rangeClosed(20, 20);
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
          datanodeInfo.getID(), "/data1-" + datanodeInfo.getUuidString(),
          STORAGE_CAPACITY, 0, 100L,  StorageTypeProto.DISK);
      MetadataStorageReportProto metaStorage1 =
          HddsTestUtils.createMetadataStorageReport(
          "/metadata1-" + datanodeInfo.getUuidString(),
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
          "/data1-" + datanodes.get(2).getUuidString(),
          STORAGE_CAPACITY, 90L, 10L, StorageTypeProto.DISK);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
      StorageReportProto storage3 = HddsTestUtils.createStorageReport(
          dnInfos.get(3).getID(),
          "/data1-" + dnInfos.get(3).getUuidString(),
          STORAGE_CAPACITY, 80L, 20L, StorageTypeProto.DISK);
      dnInfos.get(3).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage3)));
      StorageReportProto storage4 = HddsTestUtils.createStorageReport(
          dnInfos.get(4).getID(),
          "/data1-" + dnInfos.get(4).getUuidString(),
          STORAGE_CAPACITY, 70L, 30L, StorageTypeProto.DISK);
      dnInfos.get(4).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage4)));
    } else if (datanodeCount > 3) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + dnInfos.get(2).getUuidString(),
          STORAGE_CAPACITY, 90L, 10L, StorageTypeProto.DISK);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
      StorageReportProto storage3 = HddsTestUtils.createStorageReport(
          dnInfos.get(3).getID(),
          "/data1-" + dnInfos.get(3).getUuidString(),
          STORAGE_CAPACITY, 80L, 20L, StorageTypeProto.DISK);
      dnInfos.get(3).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage3)));
    } else if (datanodeCount > 2) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + dnInfos.get(2).getUuidString(),
          STORAGE_CAPACITY, 84L, 16L, StorageTypeProto.DISK);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
    }

    // create mock node manager
    nodeManager = Mockito.mock(NodeManager.class);
    when(nodeManager.hasAvailableSpace(any(DatanodeInfo.class))).thenReturn(true);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(new ArrayList<>(datanodes));
    for (DatanodeInfo dn: dnInfos) {
      when(nodeManager.getNode(dn.getID()))
          .thenReturn(dn);
    }
    when(nodeManager.getClusterNetworkTopologyMap())
        .thenReturn(cluster);

    // HostMap and shadowList will be set in each test.
    dataCenterManager = Mockito.mock(DataCenterManager.class);

    // create placement policy instances
    metrics = SCMContainerPlacementMetrics.create();
    policy = new SCMContainerPlacementDataRecovery(
        nodeManager, dataCenterManager, conf, cluster, true, metrics);
    policyNoFallback = new SCMContainerPlacementDataRecovery(
        nodeManager, dataCenterManager, conf, cluster, false, metrics);
  }

  /**
   * Table of DN.
   * | DC | DN |
   * | -- | -- |
   * | dc0 | dn0, dn1, dn2, dn3, dn4 |
   * | dc1 | dn5, dn6, dn7, dn8, dn9 |
   * | dc2 | dn10, dn11, dn12, dn13, dn14 |
   * | dc3 | dn15, dn16, dn17, dn18, dn19 |
   *
   * Table of DC Host.
   * | source DC | Host DC |
   * |---|---|
   * | dc0 | NA |
   * | dc1 | dc2 |
   * | dc3 | dc1,dc2 |
   */
  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeOneWayHost(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    map.put("dc3", Arrays.asList("dc1", "dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(map);

    assumeTrue(datanodeCount > NODE_PER_DATACENTER);
    int nodeRequired;
    List<DatanodeDetails> usedNodes = new ArrayList<>();

    // One Replicas in dc0.
    // The new one should also be in dc0, since dc0 has no hostDc
    nodeRequired = 1;
    usedNodes.clear();
    usedNodes.add(datanodes.get(0));

    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertTrue(cluster.isSameAncestor(datanodeDetails.get(0),
        usedNodes.get(0), 2));

    // One Replicas in dc1.
    // The new one should also be in dc2, we always fulfill hostDc at first
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(5));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertFalse(cluster.isSameAncestor(datanodeDetails.get(0),
        usedNodes.get(0), 2));
    assertEquals(cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName(), "dc2");

    // Two Replicas in dc0.
    // The new one should also be in dc0, since dc0 has no hostDc
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(1));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertTrue(cluster.isSameAncestor(datanodeDetails.get(0),
        usedNodes.get(0), 2));
    assertTrue(cluster.isSameAncestor(datanodeDetails.get(0),
        usedNodes.get(1), 2));

    // Two Replicas in dc1.
    // The new one should be in dc2;
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(5));
    usedNodes.add(datanodes.get(6));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertFalse(cluster.isSameAncestor(datanodeDetails.get(0),
        usedNodes.get(1), 2));
    assertFalse(cluster.isSameAncestor(datanodeDetails.get(0),
        usedNodes.get(1), 2));
    assertEquals(cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName(), "dc2");

    // One Replicas in dc1, one replica in dc2;
    // the new one should be in dc1;
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(5));
    usedNodes.add(datanodes.get(10));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertEquals("dc1", cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName());

    // Two replica in dc2;
    // the new one should be in dc2;
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(11));
    usedNodes.add(datanodes.get(10));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertEquals("dc2", cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName());

    // One replica in dc0, one replica in dc1
    // the new one should be in dc2;
    // they have no host relation, but "dc1" is lexi-larger than "dc0", so "dc1" is sourceDc
    // and "dc2" as hostDc will be allocated.
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(0));
    usedNodes.add(datanodes.get(5));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(nodeRequired, datanodeDetails.size());
    assertEquals("dc2", cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName());
  }

  /**
   * Table of DN.
   * | DC | DN |
   * | -- | -- |
   * | dc0 | dn0, dn1, dn2, dn3, dn4 |
   * | dc1 | dn5, dn6, dn7, dn8, dn9 |
   * | dc2 | dn10, dn11, dn12, dn13, dn14 |
   * | dc3 | dn15, dn16, dn17, dn18, dn19 |
   *
   * Table of DC Host.
   * | source DC | Host DC |
   * |---|---|
   * | dc0 | NA |
   * | dc1 | dc2 |
   * | dc2 | dc1 |
   * | dc3 | dc1,dc2 |
   */
  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeTwoWayHost(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    map.put("dc2", Arrays.asList("dc1"));
    map.put("dc3", Arrays.asList("dc1", "dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(map);

    assumeTrue(datanodeCount > NODE_PER_DATACENTER);
    int nodeRequired;
    List<DatanodeDetails> usedNodes = new ArrayList<>();

    // One Replicas in dc1, one replica in dc2.
    // The new one should also be in dc0, since dc0 has no hostDc
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(5));
    usedNodes.add(datanodes.get(10));

    Map<String, Integer> cntMap = new HashMap<>();
    for (int i = 0; i < 100; i++) {
      List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
          usedNodes, null, null, nodeRequired, 0, 15);
      assertEquals(nodeRequired, datanodeDetails.size());
      String dcName = cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName();
      cntMap.put(dcName, cntMap.getOrDefault(dcName, 0) + 1);
    }
    assertEquals(2, cntMap.size());
  }

  /**
   * Table of DN.
   * | DC | DN |
   * | -- | -- |
   * | dc0 | dn0, dn1, dn2, dn3, dn4 |
   * | dc1 | dn5, dn6, dn7, dn8, dn9 |
   * | dc2 | dn10, dn11, dn12, dn13, dn14 |
   * | dc3 | dn15, dn16, dn17, dn18, dn19 |
   *
   * Table of DC Host.
   * | source DC | Host DC |
   * |---|---|
   * | dc0 | NA |
   * | dc1 | dc2 |
   * | dc2 | dc3 |
   *
   * * List of DC shadow
   * [dc2]
   */
  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void chooseNodeOneWayHostWithShadow(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    map.put("dc2", Arrays.asList("dc3"));
    List<String> shadow = new ArrayList<>();
    shadow.add("dc2");
    when(dataCenterManager.getHostMap()).thenReturn(map);
    when(dataCenterManager.getShadow()).thenReturn(shadow);

    assumeTrue(datanodeCount > NODE_PER_DATACENTER);
    int nodeRequired;
    List<DatanodeDetails> usedNodes = new ArrayList<>();

    // Two Replicas in dc1.
    // Empty list will be return, since dc2 is in shadow
    nodeRequired = 1;
    usedNodes.clear();

    usedNodes.add(datanodes.get(5));
    usedNodes.add(datanodes.get(6));

    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(0, datanodeDetails.size());

    // One Replicas in dc1.
    // One DN will be return, since dc2 is in shadow
    nodeRequired = 2;
    usedNodes.clear();

    usedNodes.add(datanodes.get(5));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(1, datanodeDetails.size());
    assertEquals("dc1", cluster.getAncestor(datanodeDetails.get(0), 2).getNetworkName());

    // One Replicas in dc2.
    // Two DNs will be return, since shadow only affect hostDC
    nodeRequired = 2;
    usedNodes.clear();

    usedNodes.add(datanodes.get(10));

    datanodeDetails = policy.chooseDatanodes(
        usedNodes, null, null, nodeRequired, 0, 15);
    assertEquals(2, datanodeDetails.size());
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testValidateContainerPlacement(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    map.put("dc2", Arrays.asList("dc3"));
    map.put("dc3", Arrays.asList("dc4"));
    when(dataCenterManager.getHostMap()).thenReturn(map);

    List<DatanodeDetails> dns = new ArrayList<>();
    ContainerPlacementStatus stat;

    // Zero replica in dc0
    dns.clear();
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(3, stat.misReplicationCount());

    // One replica in dc0
    dns.clear();
    dns.add(datanodes.get(0));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(2, stat.misReplicationCount());

    // two replica in dc0
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // three replica in dc0
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    dns.add(datanodes.get(2));
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // three replica in dc0, but replicas 1
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    dns.add(datanodes.get(2));
    stat = policy.validateContainerPlacement(dns, 1);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // One replica in dc0, One replica in dc1
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(5));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(2, stat.misReplicationCount());

    // One replica in dc1
    dns.clear();
    dns.add(datanodes.get(5));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(2, stat.misReplicationCount());

    // Two replica in dc1
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(6));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Three replica in dc1
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(6));
    dns.add(datanodes.get(7));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // One replica in dc1, one replica in dc2
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(10));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Two replica in dc2, one replica in dc1
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(10));
    dns.add(datanodes.get(11));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Two replica in dc2, one replica in dc3
    dns.clear();
    dns.add(datanodes.get(10));
    dns.add(datanodes.get(11));
    dns.add(datanodes.get(15));
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // One replica in dc1, one replica in dc3
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(15));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(2, stat.misReplicationCount());
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testValidateContainerPlacementWithShadow(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    map.put("dc2", Arrays.asList("dc3"));
    when(dataCenterManager.getHostMap()).thenReturn(map);
    List<String> shadow = new ArrayList<>();
    shadow.add("dc2");
    when(dataCenterManager.getShadow()).thenReturn(shadow);

    List<DatanodeDetails> dns = new ArrayList<>();
    ContainerPlacementStatus stat;

    // One replica in dc0
    dns.clear();
    dns.add(datanodes.get(0));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(2, stat.misReplicationCount());

    // two replica in dc0
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // three replica in dc0
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(1));
    dns.add(datanodes.get(2));
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // One replica in dc0, One replica in dc1
    // One replica need to be added to dc1
    // One replica need to be added to dc2, but dc2 is in shadow, so skip this step
    dns.clear();
    dns.add(datanodes.get(0));
    dns.add(datanodes.get(5));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // One replica in dc1
    // One replica need to be added to dc1,
    // One replica need to be in dc2, but dc2 in shadow, so skip
    dns.clear();
    dns.add(datanodes.get(5));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Two replica in dc1,
    // one replica needs to be in dc2, but dc2 is in shadow,
    // so policy satisfied.
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(6));
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // Three replica in dc1
    // one replica needs to be in dc2, but dc2 is in shadow,
    // so policy satisfied
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(6));
    dns.add(datanodes.get(7));
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // One replica in dc1, one replica in dc2
    // another replica needs to be in dc1.
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(10));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Two replica in dc2, one replica in dc1
    // one replica needs to be in dc3
    dns.clear();
    dns.add(datanodes.get(5));
    dns.add(datanodes.get(10));
    dns.add(datanodes.get(11));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Two replica in dc2, one replica in dc3
    dns.clear();
    dns.add(datanodes.get(10));
    dns.add(datanodes.get(11));
    dns.add(datanodes.get(15));
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());
  }

  @ParameterizedTest
  @MethodSource("numDatanodes")
  public void testValidateContainerPlacementWithOutsideDatanodeDetails(int datanodeCount) throws SCMException {
    setup(datanodeCount);
    // Only run this test for the full set of DNs. 5 DNs per rack on 3 racks.
    assumeTrue(datanodeCount == 15);
    List<DatanodeDetails> dns = new ArrayList<>();
    // First 5 node are on the same rack
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(1)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(2)));
    ContainerPlacementStatus stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(1, stat.misReplicationCount());

    // Pick a new list which spans 2 racks
    dns = new ArrayList<>();
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(1)));
    dns.add(toOutsideDatanodeDetails(datanodes.get(5))); // Second rack
    stat = policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());

    // Pick single DN, expecting 3 replica. Policy is not met.
    dns = new ArrayList<>();
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    stat = policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());
    assertEquals(2, stat.misReplicationCount());

    // Pick single DN, expecting 1 replica. Policy is met.
    dns = new ArrayList<>();
    dns.add(toOutsideDatanodeDetails(datanodes.get(0)));
    stat = policy.validateContainerPlacement(dns, 1);
    assertTrue(stat.isPolicySatisfied());
    assertEquals(0, stat.misReplicationCount());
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

  ContainerReplicaInfo genReplicaInfo(DatanodeDetails holdingDN) {
    HddsProtos.SCMContainerReplicaProto proto =
        HddsProtos.SCMContainerReplicaProto.newBuilder()
            .setKeyCount(10)
            .setBytesUsed(12345)
            .setContainerID(567)
            .setPlaceOfBirth(holdingDN.getID().toString())
            .setSequenceID(5)
            .setDatanodeDetails(holdingDN.toProto(ClientVersion.CURRENT))
            .setState("CLOSED")
            .build();

    ContainerReplicaInfo info = ContainerReplicaInfo.fromProto(proto);
    return info;
  }

  private ContainerReplica createReplica(DatanodeDetails dn) {
    return ContainerReplica.newBuilder()
        .setContainerID(ContainerID.valueOf(1))
        .setContainerState(CLOSED)
        .setReplicaIndex(0)
        .setDatanodeDetails(dn)
        .build();
  }

  /**
   * Simplified setup for {@code replicasToCopyToFixMisreplication} tests.
   *
   * <p>Uses a smaller topology (3 DCs, 12 nodes) than the main
   * {@link #setup(int)} to keep tests focused and readable.
   * Every node sits on its own rack, so rack-level placement is always
   * satisfiable and never interferes with the DC-level logic under test.
   *
   * <pre>
   * Topology: 3 DCs × 4 nodes/DC = 12 nodes, 1 node per rack.
   *
   * | DC  | Datanodes (network path)                                          |
   * |-----|-------------------------------------------------------------------|
   * | dc0 | dn0(/dc0/rack0)  dn1(/dc0/rack1)  dn2(/dc0/rack2)  dn3(/dc0/rack3) |
   * | dc1 | dn4(/dc1/rack0)  dn5(/dc1/rack1)  dn6(/dc1/rack2)  dn7(/dc1/rack3) |
   * | dc2 | dn8(/dc2/rack0)  dn9(/dc2/rack1)  dn10(/dc2/rack2) dn11(/dc2/rack3)|
   * </pre>
   */
  private void setupForCopyTests() {
    conf = new OzoneConfiguration();
    conf.setStorageSize(OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN,
        1, StorageUnit.BYTES);
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());

    datanodes.clear();
    dnInfos.clear();

    int nodePerDc = 4;
    int totalNodes = 3 * nodePerDc;
    for (int i = 0; i < totalNodes; i++) {
      DatanodeDetails dn = MockDatanodeDetails.createDatanodeDetails(
          "node" + i,
          "/dc" + (i / nodePerDc) + "/rack" + (i % nodePerDc));
      datanodes.add(dn);
      cluster.add(dn);
      DatanodeInfo dnInfo = new DatanodeInfo(
          dn, NodeStatus.inServiceHealthy(),
          UpgradeUtils.defaultVersionProto(),
          HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
      StorageReportProto storage = HddsTestUtils.createStorageReport(
          dnInfo.getID(), "/data1-" + dnInfo.getUuidString(),
          STORAGE_CAPACITY, 0, 100L,
          StorageTypeProto.DISK);
      MetadataStorageReportProto metaStorage =
          HddsTestUtils.createMetadataStorageReport(
              "/metadata1-" + dnInfo.getUuidString(),
              STORAGE_CAPACITY, 0, 100L, null);
      dnInfo.updateStorageReports(
          new ArrayList<>(Arrays.asList(storage)));
      dnInfo.updateMetaDataStorageReports(
          new ArrayList<>(Arrays.asList(metaStorage)));
      dnInfos.add(dnInfo);
    }

    nodeManager = Mockito.mock(NodeManager.class);
    when(nodeManager.hasAvailableSpace(any(DatanodeInfo.class))).thenReturn(true);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(new ArrayList<>(datanodes));
    for (DatanodeInfo dn : dnInfos) {
      when(nodeManager.getNode(dn.getID()))
          .thenReturn(dn);
    }
    when(nodeManager.getClusterNetworkTopologyMap())
        .thenReturn(cluster);

    dataCenterManager = Mockito.mock(DataCenterManager.class);

    metrics = SCMContainerPlacementMetrics.create();
    policy = new SCMContainerPlacementDataRecovery(
        nodeManager, dataCenterManager, conf, cluster, true, metrics);
    policyNoFallback = new SCMContainerPlacementDataRecovery(
        nodeManager, dataCenterManager, conf, cluster, false, metrics);
  }

  /**
   * Topology: see {@link #setupForCopyTests()} — 3 DCs × 4 nodes, 12 total.
   *
   * Host map:  dc1 → [dc2]
   * Shadow:    (none)
   *
   * Replica distribution (RequiredNodes = 3, all in source DC = dc1):
   *   dn4 (/dc1/rack0), dn5 (/dc1/rack1), dn6 (/dc1/rack2)
   *
   * replicate 1 replica from dc1
   */
  @Test
  public void testReplicasToCopyAllInSourceDcHostDcEmpty() throws SCMException {
    setupForCopyTests();
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(map);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    DatanodeDetails dn4 = datanodes.get(4);   // dc1/rack0
    DatanodeDetails dn5 = datanodes.get(5);   // dc1/rack1
    DatanodeDetails dn6 = datanodes.get(6);   // dc1/rack2

    ContainerReplica r1 = createReplica(dn4);
    ContainerReplica r2 = createReplica(dn5);
    ContainerReplica r3 = createReplica(dn6);
    Map<ContainerReplica, Boolean> replicaMap = new HashMap<>();
    replicaMap.put(r1, true);
    replicaMap.put(r2, true);
    replicaMap.put(r3, true);

    List<DatanodeDetails> dns = Arrays.asList(dn4, dn5, dn6);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(dns, 3);
    assertFalse(stat.isPolicySatisfied());

    Set<ContainerReplica> toCopy =
        policy.replicasToCopyToFixMisreplication(replicaMap);

    assertEquals(1, toCopy.size(),
        "Should select 1 replica from source DC to trigger host DC migration");
    ContainerReplica copied = toCopy.iterator().next();
    assertTrue(dns.contains(copied.getDatanodeDetails()),
        "Selected replica should be from source DC (dc1)");
  }

  /**
   * Topology: see {@link #setupForCopyTests()} — 3 DCs × 4 nodes, 12 total.
   *
   * Host map:  dc1 → [dc2]
   * Shadow:    [dc2]
   *
   * Replica distribution (RequiredNodes = 3, all in source DC = dc1):
   *   dn4 (/dc1/rack0) ,dn5 (/dc1/rack1), dn6 (/dc1/rack2)
   *
   * Rack-level is fine, Shadow suppresses host-DC migration, so do not replicat any replica
   */
  @Test
  public void testReplicasToCopyAllInSourceDcHostDcInShadow()
      throws SCMException {
    setupForCopyTests();
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(map);
    when(dataCenterManager.getShadow()).thenReturn(Arrays.asList("dc2"));

    DatanodeDetails dn4 = datanodes.get(4);   // dc1/rack0
    DatanodeDetails dn5 = datanodes.get(5);   // dc1/rack1
    DatanodeDetails dn6 = datanodes.get(6);   // dc1/rack2

    List<DatanodeDetails> dns = Arrays.asList(dn4, dn5, dn6);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());

    Map<ContainerReplica, Boolean> replicaMap = new HashMap<>();
    replicaMap.put(createReplica(dn4), true);
    replicaMap.put(createReplica(dn5), true);
    replicaMap.put(createReplica(dn6), true);

    Set<ContainerReplica> toCopy =
        policy.replicasToCopyToFixMisreplication(replicaMap);

    assertEquals(0, toCopy.size(),
        "Should return empty when host DC is in shadow");
  }

  /**
   * Topology: see {@link #setupForCopyTests()} — 3 DCs × 4 nodes, 12 total.
   *
   * Host map:  dc1 → [dc2]
   * Shadow:    (none)
   *
   * Replica distribution (RequiredNodes = 3, all in dc0):
   *   dn0 (/dc0/rack0), dn1 (/dc0/rack1), dn2 (/dc0/rack2)
   *
   * No replica in source or target DC and Rack-level is fine, so do not replicat any replica

   */
  @Test
  public void testReplicasToCopyNoHostDcConfigured() throws SCMException {
    setupForCopyTests();
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(map);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    DatanodeDetails dn0 = datanodes.get(0);   // dc0/rack0
    DatanodeDetails dn1 = datanodes.get(1);   // dc0/rack1
    DatanodeDetails dn2 = datanodes.get(2);   // dc0/rack2

    Map<ContainerReplica, Boolean> replicaMap = new HashMap<>();
    replicaMap.put(createReplica(dn0), true);
    replicaMap.put(createReplica(dn1), true);
    replicaMap.put(createReplica(dn2), true);

    List<DatanodeDetails> dns = Arrays.asList(dn0, dn1, dn2);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(dns, 3);
    assertTrue(stat.isPolicySatisfied());

    Set<ContainerReplica> toCopy = policy.replicasToCopyToFixMisreplication(replicaMap);

    assertEquals(0, toCopy.size(),
        "Should return empty when no host DC is configured");
  }

  /**
   * Topology: see {@link #setupForCopyTests()} — 3 DCs × 4 nodes, 12 total.
   *
   * Host map:  dc1 → [dc2]
   * Shadow:    (none)
   *
   * Replica distribution (RequiredNodes = 3):
   *   dn4 (/dc1/rack0), dn5 (/dc1/rack1) , dn8 (/dc2/rack0)
   *
   *   Source DC = dc1 (2 replicas, the most).
   *   Host DC  = dc2, hostHave = 1 ≥ HOST_DC_HARD_TARGET (1) → satisfied.
   *
   */
  @Test
  public void testReplicasToCopyHostDcAlreadySatisfied() throws SCMException {
    setupForCopyTests();
    Map<String, List<String>> map = new HashMap<>();
    map.put("dc1", Arrays.asList("dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(map);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    DatanodeDetails dn4 = datanodes.get(4);    // dc1/rack0
    DatanodeDetails dn5 = datanodes.get(5);    // dc1/rack1
    DatanodeDetails dn8 = datanodes.get(8);    // dc2/rack0

    ContainerReplica r1 = createReplica(dn4);
    ContainerReplica r2 = createReplica(dn5);
    ContainerReplica r3 = createReplica(dn8);
    Map<ContainerReplica, Boolean> replicaMap = new HashMap<>();
    replicaMap.put(r1, true);
    replicaMap.put(r2, true);
    replicaMap.put(r3, true);

    List<DatanodeDetails> dns = Arrays.asList(dn4, dn5, dn8);
    ContainerPlacementStatus stat =
        policy.validateContainerPlacement(dns, 3);

    assertTrue(stat.isPolicySatisfied());
    assertTrue(policy.replicasToCopyToFixMisreplication(replicaMap).isEmpty());
  }
}
