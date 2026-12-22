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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.DECOMMISSIONING;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState.IN_SERVICE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeState.HEALTHY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_CHOOSE_NODE_MAX_RETRY;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.MetadataStorageReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.StorageReportProto;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Test for the scm container rack aware placement.
 */
public class TestSCMContainerPlacementDataCenterAwareSpecialCase {
  private NetworkTopology cluster;
  private OzoneConfiguration conf;
  private NodeManager nodeManager;
  private final Integer datanodeCount = 20;
  private final List<DatanodeDetails> datanodes = new ArrayList<>();
  private final List<DatanodeInfo> dnInfos = new ArrayList<>();
  // policy with fallback capability
  private SCMContainerPlacementRackAware policy;
  // policy prohibit fallback
  private SCMContainerPlacementRackAware policyNoFallback;
  // node storage capacity
  private static final long STORAGE_CAPACITY = 100L;
  private SCMContainerPlacementMetrics metrics;
  private static final int NODE_PER_DATACENTER = 10;
  private static final int NODE_PER_RACK = 5;

  public TestSCMContainerPlacementDataCenterAwareSpecialCase() {
  }

  public List<DatanodeDetails> initDatanodes() {
    List<DatanodeDetails> dns = new ArrayList<>();
    dns.add(createDatanodeDetails("dn0", "10.0.2.1", "/dc1/rackD434", IN_SERVICE));
    dns.add(createDatanodeDetails("dn1", "10.0.1.2", "/dc1/rackB035", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn2", "10.0.1.3", "/dc1/rackB033", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn3", "10.0.2.4", "/dc1/rackD437", IN_SERVICE));
    dns.add(createDatanodeDetails("dn4", "10.0.2.5", "/dc1/rackD437", IN_SERVICE));
    dns.add(createDatanodeDetails("dn5", "10.0.1.6", "/dc1/rackB031", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn6", "10.0.2.7", "/dc1/rackD408", IN_SERVICE));
    dns.add(createDatanodeDetails("dn7", "10.0.2.8", "/dc1/rackD437", IN_SERVICE));
    dns.add(createDatanodeDetails("dn8", "10.0.1.9", "/dc1/rackB036", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn9", "10.0.2.10", "/dc1/rackD408", IN_SERVICE));
    dns.add(createDatanodeDetails("dn10", "10.0.2.11", "/dc1/rackD444", IN_SERVICE));
    dns.add(createDatanodeDetails("dn11", "10.0.2.12", "/dc1/rackD408", IN_SERVICE));
    dns.add(createDatanodeDetails("dn12", "10.0.1.13", "/dc1/rackB036", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn13", "10.0.1.14", "/dc1/rackB032", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn14", "10.0.1.15", "/dc1/rackB034", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn15", "10.0.2.16", "/dc1/rackD440", IN_SERVICE));
    dns.add(createDatanodeDetails("dn16", "10.0.1.17", "/dc1/rackB035", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn17", "10.0.1.18", "/dc1/rackB031", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn18", "10.0.1.19", "/dc1/rackB031", DECOMMISSIONING));
    dns.add(createDatanodeDetails("dn19", "10.0.2.20", "/dc1/rackD435", IN_SERVICE));
    return dns;
  }

  private static DatanodeDetails createDatanodeDetails(String hostname, String ipAddress, String networkLocation,
      NodeOperationalState state) {
    DatanodeDetails dn = MockDatanodeDetails.createDatanodeDetails(DatanodeID.randomID(), hostname, ipAddress,
        networkLocation);
    dn.setPersistedOpState(state);
    return dn;
  }

  @BeforeEach
  public void setup() {
    //initialize network topology instance
    conf = new OzoneConfiguration();
    conf.setInt(OZONE_SCM_CONTAINER_PLACEMENT_CHOOSE_NODE_MAX_RETRY, 10);
    // We are using small units here
    conf.setStorageSize(OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN,
        1, StorageUnit.BYTES);
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());

    List<DatanodeDetails> dns = initDatanodes();
    for (DatanodeDetails datanodeDetails: dns) {
      DatanodeInfo datanodeInfo = new DatanodeInfo(
          datanodeDetails, NodeStatus.valueOf(datanodeDetails.getPersistedOpState(), HEALTHY),
          UpgradeUtils.defaultVersionProto(),
          HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
      StorageReportProto storage1 = HddsTestUtils.createStorageReport(
          datanodeInfo.getID(), "/data1-" + datanodeInfo.getID(),
          STORAGE_CAPACITY, 0, 100L, null);
      MetadataStorageReportProto metaStorage1 =
          HddsTestUtils.createMetadataStorageReport(
              "/metadata1-" + datanodeInfo.getID(),
              STORAGE_CAPACITY, 0, 100L, null);
      datanodeInfo.updateStorageReports(
          new ArrayList<>(Arrays.asList(storage1)));
      datanodeInfo.updateMetaDataStorageReports(
          new ArrayList<>(Arrays.asList(metaStorage1)));

      datanodes.add(datanodeDetails);
      cluster.add(datanodeDetails);
      dnInfos.add(datanodeInfo);
    }

    if (datanodeCount > 4) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + datanodes.get(2).getID(),
          STORAGE_CAPACITY, 90L, 10L, null);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
      StorageReportProto storage3 = HddsTestUtils.createStorageReport(
          dnInfos.get(3).getID(),
          "/data1-" + dnInfos.get(3).getID(),
          STORAGE_CAPACITY, 80L, 20L, null);
      dnInfos.get(3).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage3)));
      StorageReportProto storage4 = HddsTestUtils.createStorageReport(
          dnInfos.get(4).getID(),
          "/data1-" + dnInfos.get(4).getID(),
          STORAGE_CAPACITY, 70L, 30L, null);
      dnInfos.get(4).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage4)));
    } else if (datanodeCount > 3) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + dnInfos.get(2).getID(),
          STORAGE_CAPACITY, 90L, 10L, null);
      dnInfos.get(2).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage2)));
      StorageReportProto storage3 = HddsTestUtils.createStorageReport(
          dnInfos.get(3).getID(),
          "/data1-" + dnInfos.get(3).getID(),
          STORAGE_CAPACITY, 80L, 20L, null);
      dnInfos.get(3).updateStorageReports(
          new ArrayList<>(Arrays.asList(storage3)));
    } else if (datanodeCount > 2) {
      StorageReportProto storage2 = HddsTestUtils.createStorageReport(
          dnInfos.get(2).getID(),
          "/data1-" + dnInfos.get(2).getID(),
          STORAGE_CAPACITY, 84L, 16L, null);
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

  @Test
  public void testHere() throws SCMException {
    // test choose new datanodes for under replicated pipeline
    // 3 replicas, two existing datanodes on same rack
    int nodeNum = 3;
    List<DatanodeDetails> excludedNodes = new ArrayList<>();

    // all three existing replicas are on decommissioning datanodes
    excludedNodes.add(datanodes.get(5));
    excludedNodes.add(datanodes.get(14));
    excludedNodes.add(datanodes.get(16));
    List<DatanodeDetails> datanodeDetails = policy.chooseDatanodes(
        excludedNodes, null, nodeNum, 0, 15);
    assertEquals(nodeNum, datanodeDetails.size());
    assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(0)));
    assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(1)));
    assertFalse(cluster.isSameParent(datanodeDetails.get(0),
        excludedNodes.get(2)));
  }
}
