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

import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.MetadataStorageReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.StorageReportProto;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Test for PipelinePlacementDataCenterAwareRackScatter.
 */
public class TestPipelinePlacementDataCenterAwareRackScatter {
  private static final long STORAGE_CAPACITY = 100L;

  private DataCenterManager dataCenterManager;
  private OzoneConfiguration conf;
  private NetworkTopologyImpl cluster;
  private NodeManager nodeManager;
  private PipelineStateManager stateManager;
  private PlacementPolicy placementPolicy;

  @BeforeEach
  public void init() {
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    conf = new OzoneConfiguration();
    dataCenterManager = Mockito.mock(DataCenterManager.class);
  }

  private void initNodeManager(List<DatanodeDetails> nodes) throws SCMException {
    List<DatanodeInfo> datanodeInfos = nodes.stream().map(this::createDatanodeInfo).collect(Collectors.toList());
    nodeManager = Mockito.mock(NodeManager.class);
    stateManager = Mockito.mock(PipelineStateManager.class);
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(cluster);
    when(nodeManager.hasAvailableSpace(any(DatanodeInfo.class))).thenReturn(true);
    // pipeline limit is not under test here
    when(nodeManager.pipelineLimit(any(DatanodeDetails.class), any(ReplicationType.class)))
        .thenReturn(Integer.MAX_VALUE);
    List<DatanodeDetails> datanodeDetails = new ArrayList<>();
    for (DatanodeInfo datanodeInfo : datanodeInfos) {
      datanodeDetails.add(datanodeInfo);
    }
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy())).thenReturn(datanodeDetails);
    for (DatanodeInfo datanodeInfo : datanodeInfos) {
      when(nodeManager.getNode(datanodeInfo.getID()))
          .thenReturn(datanodeInfo);
    }
    PipelinePlacementDataCenterAwareRackScatter rackScatter =
        new PipelinePlacementDataCenterAwareRackScatter(
            nodeManager, stateManager,
            dataCenterManager, conf, ReplicationType.RATIS);
    placementPolicy = rackScatter;
  }

  private DatanodeInfo createDatanodeInfo(DatanodeDetails dn) {
    DatanodeInfo di = new DatanodeInfo(dn, NodeStatus.inServiceHealthy(),
        UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    StorageReportProto storage = HddsTestUtils.createStorageReport(
        di.getID(), "/data1-" + di.getID(),
        STORAGE_CAPACITY, 0L, STORAGE_CAPACITY, null);
    MetadataStorageReportProto metaStorage =
        HddsTestUtils.createMetadataStorageReport(
            "/metadata1-" + di.getID(),
            STORAGE_CAPACITY, 0L, STORAGE_CAPACITY, null);
    di.updateStorageReports(new ArrayList<>(Collections.singletonList(storage)));
    di.updateMetaDataStorageReports(
        new ArrayList<>(Collections.singletonList(metaStorage)));
    return di;
  }

  private List<DatanodeDetails> createDatanodes(String dc, int racks,
      int nodesPerRack) {
    List<DatanodeDetails> nodes = new ArrayList<>();
    for (int r = 0; r < racks; r++) {
      for (int n = 0; n < nodesPerRack; n++) {
        String host = dc + "-h" + r + "-" + n;
        DatanodeDetails dn = MockDatanodeDetails.createDatanodeDetails(
            host, "/" + dc + "/rack" + r);
        cluster.add(dn);
        nodes.add(dn);
      }
    }
    return nodes;
  }

  private int getRackCount(List<DatanodeDetails> dns) {
    Set<Node> racks = dns.stream()
        .map(dn -> dn.getAncestor(1))
        .collect(Collectors.toSet());
    return racks.size();
  }

  private String getDataCenter(String networkLocation) {
    if (networkLocation == null) {
      return "";
    }
    String[] parts = networkLocation.split("/");
    for (String part : parts) {
      if (!part.isEmpty()) {
        return part;
      }
    }
    return "";
  }

  private int getDataCenterCount(List<DatanodeDetails> dns) {
    return (int) dns.stream()
        .map(dn -> getDataCenter(dn.getNetworkLocation()))
        .distinct()
        .count();
  }

  private int getRackMaxMinDiff(List<DatanodeDetails> dns) {
    if (dns.isEmpty()) {
      return 0;
    }
    HashMap<Node, Integer> counts = new HashMap<>();
    for (DatanodeDetails dn : dns) {
      Node rack = dn.getAncestor(1);
      counts.put(rack, counts.getOrDefault(rack, 0) + 1);
    }
    int max = 0;
    int min = Integer.MAX_VALUE;
    for (int count : counts.values()) {
      max = Math.max(max, count);
      min = Math.min(min, count);
    }
    return max - min;
  }

  @Test
  public void testChooseNodesInSingleDcAndScatterRacks() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    int rackCount = 4;
    nodes.addAll(createDatanodes("dc1", rackCount, 2));
    nodes.addAll(createDatanodes("dc2", rackCount, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    for (int nodesRequired = 3; nodesRequired < 8; nodesRequired++) {
      List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
          new ArrayList<>(), new ArrayList<>(), nodesRequired, 0, 0);
      Assertions.assertEquals(nodesRequired, chosen.size());
      Assertions.assertEquals(1, getDataCenterCount(chosen));
      Assertions.assertEquals(Math.min(rackCount, nodesRequired), getRackCount(chosen));
    }
  }

  @Test
  public void testDefaultKeepsRackInternalOrder()
      throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    int rackCount = 4;
    nodes.addAll(createDatanodes("dc1", rackCount, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
        new ArrayList<>(), new ArrayList<>(), rackCount, 0, 0);

    Assertions.assertEquals(rackCount, chosen.size());
    Assertions.assertEquals(rackCount, getRackCount(chosen));
    Assertions.assertTrue(chosen.stream()
        .allMatch(dn -> dn.getHostName().endsWith("-0")));
  }

  @Test
  public void testEcEnablesRackInternalRandomization()
      throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 4, 2));
    initNodeManager(nodes);

    PipelinePlacementDataCenterAwareRackScatter rackScatter =
        new PipelinePlacementDataCenterAwareRackScatter(
            nodeManager, Mockito.mock(PipelineStateManager.class),
            dataCenterManager, conf, ReplicationType.EC);

    Assertions.assertEquals(ReplicationType.EC, rackScatter.getReplicationType());
  }

  @Test
  public void testChooseNodesAvoidsShadowDc() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    int rackCount = 4;
    nodes.addAll(createDatanodes("dc1", rackCount, 2));
    nodes.addAll(createDatanodes("dc2", rackCount, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.singletonList("dc1"));

    for (int nodesRequired = 3; nodesRequired < 8; nodesRequired++) {
      List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
          new ArrayList<>(), new ArrayList<>(), nodesRequired, 0, 0);
      Assertions.assertEquals(nodesRequired, chosen.size());
      Assertions.assertEquals(1, getDataCenterCount(chosen));
      Assertions.assertEquals(Math.min(rackCount, nodesRequired), getRackCount(chosen));
      Assertions.assertTrue(chosen.stream()
          .allMatch(dn -> dn.getNetworkLocation().startsWith("/dc2")));
    }
  }

  @Test
  public void testChooseNodesWhenOnlyOneRackInDc() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 1, 3));
    nodes.addAll(createDatanodes("dc2", 2, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.singletonList("dc2"));

    List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
        new ArrayList<>(), new ArrayList<>(), 3, 0, 0);
    Assertions.assertEquals(3, chosen.size());
    Assertions.assertEquals(1, getDataCenterCount(chosen));
    Assertions.assertEquals(1, getRackCount(chosen));
    Assertions.assertTrue(chosen.stream()
        .allMatch(dn -> dn.getNetworkLocation().startsWith("/dc1")));
  }

  @Test
  public void testRackSelectionBalanced() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 6, 5));
    nodes.addAll(createDatanodes("dc2", 3, 5));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    for (int nodesRequired = 3; nodesRequired < 20; nodesRequired++) {
      List<DatanodeDetails> usedNodes = new ArrayList<>();
      usedNodes.add(nodes.get(nodesRequired));
      List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
          usedNodes, new ArrayList<>(), null, nodesRequired, 0, 0);
      Assertions.assertEquals(nodesRequired, chosen.size());
      Assertions.assertEquals(1, getDataCenterCount(chosen));
      Assertions.assertTrue(getRackMaxMinDiff(chosen) <= 1);
    }
  }

  @Test
  public void testUsedNodesPreferUnusedRacks() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 3, 1));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    List<DatanodeDetails> usedNodes = new ArrayList<>();
    usedNodes.add(nodes.get(0));
    Node usedRack = usedNodes.get(0).getAncestor(1);

    List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
        usedNodes, new ArrayList<>(), null, 2, 0, 0);
    Assertions.assertEquals(2, chosen.size());
    Assertions.assertTrue(chosen.stream()
        .noneMatch(dn -> dn.getAncestor(1).equals(usedRack)));
  }

  @Test
  public void testExcludedNodesNotReturned() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 2, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    List<DatanodeDetails> excluded = new ArrayList<>();
    excluded.add(nodes.get(0));
    List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
        excluded, new ArrayList<>(), 2, 0, 0);
    Assertions.assertEquals(2, chosen.size());
    Assertions.assertFalse(chosen.contains(excluded.get(0)));
    Assertions.assertEquals(2, getRackCount(chosen));
  }

  @Test
  public void testThrowsWhenNoDcHasEnoughNodes() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 1, 2));
    nodes.addAll(createDatanodes("dc2", 1, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    SCMException ex = Assertions.assertThrows(SCMException.class, () ->
        placementPolicy.chooseDatanodes(
            new ArrayList<>(), new ArrayList<>(), 3, 0, 0));
    Assertions.assertTrue(ex.getMessage()
        .contains("Unable to find datanodes under all DataCenters."));
  }

  @Test
  public void testFavoredNodePrioritizesItsDataCenter() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 3, 2));
    nodes.addAll(createDatanodes("dc2", 3, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());

    DatanodeDetails favoredNode = nodes.stream()
        .filter(dn -> dn.getNetworkLocation().startsWith("/dc2/"))
        .findFirst().get();
    List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
        new ArrayList<>(), new ArrayList<>(), Collections.singletonList(favoredNode),
        3, 0, 0);
    Assertions.assertEquals(3, chosen.size());
    Assertions.assertTrue(chosen.stream()
        .allMatch(dn -> dn.getNetworkLocation().startsWith("/dc2/")));
  }

  @Test
  public void testFavoredNodeInShadowDcIsIgnored() throws Exception {
    List<DatanodeDetails> nodes = new ArrayList<>();
    nodes.addAll(createDatanodes("dc1", 3, 2));
    nodes.addAll(createDatanodes("dc2", 3, 2));
    initNodeManager(nodes);
    when(dataCenterManager.getShadow()).thenReturn(Collections.singletonList("dc2"));

    DatanodeDetails favoredNode = nodes.stream()
        .filter(dn -> dn.getNetworkLocation().startsWith("/dc2/"))
        .findFirst().get();
    List<DatanodeDetails> chosen = placementPolicy.chooseDatanodes(
        new ArrayList<>(), new ArrayList<>(), Collections.singletonList(favoredNode),
        3, 0, 0);
    Assertions.assertEquals(3, chosen.size());
    Assertions.assertTrue(chosen.stream()
        .allMatch(dn -> dn.getNetworkLocation().startsWith("/dc1/")));
  }
}
