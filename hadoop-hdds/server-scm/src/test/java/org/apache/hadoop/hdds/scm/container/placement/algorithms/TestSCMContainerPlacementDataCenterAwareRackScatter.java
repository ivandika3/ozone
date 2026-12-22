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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.MetadataStorageReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.StorageReportProto;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.Node;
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
import org.mockito.Mockito;

/**
 * Tests for SCMContainerPlacementDataCenterAwareRackScatter.
 */
public class TestSCMContainerPlacementDataCenterAwareRackScatter {

  private static final long STORAGE_CAPACITY = 100L;

  private OzoneConfiguration conf;
  private NetworkTopology cluster;
  private NodeManager nodeManager;
  private DataCenterManager dataCenterManager;
  private SCMContainerPlacementMetrics metrics;
  private SCMContainerPlacementDataCenterAwareRackScatter policy;

  private final List<DatanodeDetails> allDatanodes = new ArrayList<>();
  private final List<DatanodeInfo> allDnInfos = new ArrayList<>();
  private final Map<String, DatanodeDetails> dnsByKey = new LinkedHashMap<>();

  @BeforeEach
  public void setUp() throws Exception {
    conf = new OzoneConfiguration();
    conf.setStorageSize(OZONE_DATANODE_RATIS_VOLUME_FREE_SPACE_MIN, 1, StorageUnit.BYTES);
    NodeSchema[] schemas = new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA
    };
    NodeSchemaManager.getInstance().init(schemas, true);
    metrics = SCMContainerPlacementMetrics.create();
  }

  @AfterEach
  public void tearDown() {
    if (metrics != null) {
      metrics.unRegister();
    }
  }

  private static List<DatanodeDetails> chooseDatanodes(SCMContainerPlacementDataCenterAwareRackScatter policy,
      List<DatanodeDetails> usedNodes, List<DatanodeDetails> excludedNodes, int nodeRequired) throws SCMException {
    return policy.chooseDatanodes(usedNodes, excludedNodes, new ArrayList<>(),
        nodeRequired, 0, 0);
  }

  @Test
  public void testTwoDCChooseDatanodes() throws Exception {
    List<String> dc1Nodes = Arrays.asList(
        "d1-r1-n1", "d1-r1-n2", "d1-r1-n3", "d1-r1-n4",
        "d1-r2-n1", "d1-r2-n2", "d1-r2-n3", "d1-r2-n4",
        "d1-r3-n1", "d1-r3-n2", "d1-r3-n3", "d1-r3-n4",
        "d1-r4-n1", "d1-r4-n2", "d1-r4-n3", "d1-r4-n4",
        "d1-r5-n1", "d1-r5-n2", "d1-r5-n3", "d1-r5-n4"
    );
    List<String> dc2Nodes = Arrays.asList(
        "d2-r1-n1", "d2-r2-n1", "d2-r3-n1", "d2-r3-n2", "d2-r4-n1", "d2-r4-n2", "d2-r5-n1"
    );

    List<String> allNodes = new ArrayList<>();
    allNodes.addAll(dc1Nodes);
    allNodes.addAll(dc2Nodes);
    setupChooseInput(allNodes);
    // select from DC1
    List<String> usedNodes1 = Arrays.asList("d1-r1-n1", "d1-r2-n1");
    List<String> excludeNodes1 = Arrays.asList("d1-r3-n1");
    int availableNodesCnt1 = dc1Nodes.size() - usedNodes1.size() - excludeNodes1.size();
    for (int nodeRequired = 1; nodeRequired <= allNodes.size(); nodeRequired++) {
      if (nodeRequired <= availableNodesCnt1) {
        List<DatanodeDetails> results1 =
            chooseDatanodes(policy, nodes(usedNodes1), nodes(excludeNodes1), nodeRequired);
        assertEquals(nodeRequired, results1.size());
        assertAllInDc(results1, "d1");
        assertNoOverlap(results1, nodes(usedNodes1));
        assertNoOverlap(results1, nodes(excludeNodes1));
        // 3 unused rack, r3, r4, r5, Unused DNs will be selected first.
        if (nodeRequired <= 3) {
          assertEquals(nodeRequired, rackCount(results1));
        }
      } else {
        final int finalNodeRequired = nodeRequired;
        Assertions.assertThrows(SCMException.class,
            () -> chooseDatanodes(policy, nodes(usedNodes1), nodes(excludeNodes1), finalNodeRequired));
      }
    }

    // select from DC2
    List<String> usedNodes2 = Arrays.asList("d2-r4-n1", "d2-r4-n1");
    List<String> excludeNodes2 = Arrays.asList("d2-r3-n1");
    int availableNodesCnt2 = dc2Nodes.size() - usedNodes2.size() - excludeNodes2.size();
    for (int nodeRequired = 1; nodeRequired <= allNodes.size(); nodeRequired++) {
      if (nodeRequired <= availableNodesCnt2) {
        List<DatanodeDetails> results =
            chooseDatanodes(policy, nodes(usedNodes2), nodes(excludeNodes2), nodeRequired);
        assertEquals(nodeRequired, results.size());
        assertAllInDc(results, "d2");
        assertNoOverlap(results, nodes(usedNodes2));
        assertNoOverlap(results, nodes(excludeNodes2));
        // 4 unused rack, r1, r2, r3, r5, Unused DNs will be selected first.
        if (nodeRequired <= 4) {
          assertEquals(nodeRequired, rackCount(results));
        }
      } else {
        final int finalNodeRequired = nodeRequired;
        Assertions.assertThrows(SCMException.class,
            () -> chooseDatanodes(policy, nodes(usedNodes2), nodes(excludeNodes2), finalNodeRequired));
      }
    }

    // select from DC1, all the rack have one usedNode
    List<String> usedNodes3 = Arrays.asList("d1-r1-n1", "d1-r2-n1", "d1-r3-n1", "d1-r4-n1", "d1-r5-n1");
    List<String> excludeNodes3 = Arrays.asList("d1-r1-n2");
    int availableNodesCnt3 = dc1Nodes.size() - usedNodes3.size() - excludeNodes3.size();
    for (int nodeRequired = 1; nodeRequired <= allNodes.size(); nodeRequired++) {
      if (nodeRequired <= availableNodesCnt3) {
        List<DatanodeDetails> results =
            chooseDatanodes(policy, nodes(usedNodes3), nodes(excludeNodes3), nodeRequired);
        assertEquals(nodeRequired, results.size());
        assertAllInDc(results, "d1");
        assertNoOverlap(results, nodes(usedNodes3));
        assertNoOverlap(results, nodes(excludeNodes3));
      } else {
        final int finalNodeRequired = nodeRequired;
        Assertions.assertThrows(SCMException.class,
            () -> chooseDatanodes(policy, nodes(usedNodes3), nodes(excludeNodes3), finalNodeRequired));
      }
    }
  }

  @Test
  public void testThreeDCChooseDatanodes() throws Exception {
    List<String> dc1Nodes = Arrays.asList(
        "d1-r1-n1", "d1-r1-n2", "d1-r1-n3", "d1-r1-n4",
        "d1-r2-n1", "d1-r2-n2", "d1-r2-n3", "d1-r2-n4",
        "d1-r3-n1", "d1-r3-n2", "d1-r3-n3", "d1-r3-n4",
        "d1-r4-n1", "d1-r4-n2", "d1-r4-n3", "d1-r4-n4",
        "d1-r5-n1", "d1-r5-n2", "d1-r5-n3", "d1-r5-n4"
    );
    List<String> dc2Nodes = Arrays.asList(
        "d2-r1-n1", "d2-r2-n1", "d2-r3-n1", "d2-r3-n2", "d2-r4-n1", "d2-r4-n2", "d2-r5-n1"
    );
    List<String> dc3Nodes = Arrays.asList(
        "d3-r1-n1", "d3-r2-n1", "d3-r3-n1", "d3-r3-n2", "d3-r4-n1", "d3-r4-n2", "d3-r5-n1"
    );
    // usedNode, 4 dc1, 2 dc2, then preferred dc is dc1
    List<String> usedNodes = Arrays.asList("d1-r1-n1", "d1-r1-n2", "d1-r1-n3", "d1-r1-n4", "d2-r4-n1", "d2-r4-n1");
    List<String> excludeNodes = Arrays.asList("d1-r3-n1");
    List<String> allNodes = new ArrayList<>();
    allNodes.addAll(dc1Nodes);
    allNodes.addAll(dc2Nodes);
    allNodes.addAll(dc3Nodes);
    setupChooseInput(allNodes);
    // DC1, 4 usedNodes in dc1
    int availableNodesCnt = dc1Nodes.size() - 4 - excludeNodes.size();
    for (int nodeRequired = 1; nodeRequired <= allNodes.size(); nodeRequired++) {
      if (nodeRequired <= availableNodesCnt) {
        List<DatanodeDetails> results1 = chooseDatanodes(policy, nodes(usedNodes), nodes(excludeNodes), nodeRequired);
        assertEquals(nodeRequired, results1.size());
        assertAllInDc(results1, "d1");
        assertNoOverlap(results1, nodes(usedNodes));
        assertNoOverlap(results1, nodes(excludeNodes));
        // 4 unused rack, r2, r3, r4, r5, Unused DNs will be selected first.
        if (nodeRequired <= 4) {
          assertEquals(nodeRequired, rackCount(results1));
        }
      } else {
        final int finalNodeRequired = nodeRequired;
        Assertions.assertThrows(SCMException.class,
            () -> chooseDatanodes(policy, nodes(usedNodes), nodes(excludeNodes), finalNodeRequired));
      }
    }
  }

  @Test
  public void testTwoDcValidateContainerPlacement() {
    setupChooseInput(specs(2, 3, 6), Collections.emptyList(),
        Collections.emptyList(), null);
    // 9 replicas all in d1 and spread across 3 racks -> satisfied.
    ContainerPlacementStatus status = policy.validateContainerPlacement(
        nodes(Arrays.asList(
            "d1-r1-n1", "d1-r1-n2", "d1-r1-n3",
            "d1-r2-n1", "d1-r2-n2", "d1-r2-n3",
            "d1-r3-n1", "d1-r3-n2", "d1-r3-n3")), 9);
    assertTrue(status.isPolicySatisfied());
    assertEquals(3, status.expectedPlacementCount()); // 3 rack per DC
    assertEquals(0, status.misReplicationCount());

    // 6 replicas in d1 across 3 racks -> satisfied.
    status = policy.validateContainerPlacement(nodes(Arrays.asList(
        "d1-r1-n1", "d1-r1-n2",
        "d1-r2-n1", "d1-r2-n2",
        "d1-r3-n1", "d1-r3-n2")), 6);
    assertTrue(status.isPolicySatisfied());
    assertEquals(3, status.expectedPlacementCount());
    assertEquals(0, status.misReplicationCount());

    // 9 logical replicas on one rack with repeated DNs:
    status = policy.validateContainerPlacement(nodes(Arrays.asList(
        "d1-r1-n1", "d1-r1-n2", "d1-r1-n3",
        "d1-r1-n4", "d1-r1-n5", "d1-r1-n6",
        "d1-r1-n1", "d1-r1-n2", "d1-r1-n3")), 9);
    assertFalse(status.isPolicySatisfied());
    assertEquals(3, status.expectedPlacementCount()); // 3 rack per DC
    // 9 replicas in rack1, maxReplicasPerRack = 3 ( 9 replicas / 3 rack)
    // so misReplication is 9 - 3 = 6.
    assertEquals(6, status.misReplicationCount());

    // 8 logical replicas, 4 on one rack1, 4 on one rack2:
    status = policy.validateContainerPlacement(nodes(Arrays.asList(
        "d1-r1-n1", "d1-r1-n2", "d1-r1-n3", "d1-r1-n4",
        "d1-r2-n1", "d1-r2-n2", "d1-r2-n3", "d1-r2-n4")), 9);
    assertFalse(status.isPolicySatisfied());
    assertEquals(3, status.expectedPlacementCount()); // 3 rack per DC
    // 4 on one rack1, 4 on one rack2, move one replica form rack1 and rack2 the policy will be satisfied
    assertEquals(2, status.misReplicationCount());

    // 8 replicas in preferred d1,  1 replica in d2 -> scope replica mis-replication = 1.
    status = policy.validateContainerPlacement(nodes(Arrays.asList(
        "d1-r1-n1", "d1-r1-n2", "d1-r1-n3",
        "d1-r2-n1", "d1-r2-n2", "d1-r2-n3",
        "d1-r3-n1", "d1-r3-n2", "d2-r1-n1")), 9);
    assertFalse(status.isPolicySatisfied());
    assertEquals(3, status.expectedPlacementCount()); // 3 rack per DC
    // 1 replica in d2 so misReplication is 1
    assertEquals(1, status.misReplicationCount());

    // 5 replicas in d1 + 1 in d2 -> scope replica mis-replication = 1.
    status = policy.validateContainerPlacement(nodes(Arrays.asList(
        "d1-r1-n1", "d1-r1-n2",
        "d1-r2-n1", "d1-r2-n2",
        "d1-r3-n1", "d2-r1-n1")), 6);
    assertFalse(status.isPolicySatisfied());
    assertEquals(3, status.expectedPlacementCount());
    assertEquals(1, status.misReplicationCount());
  }

  @Test
  public void testThreeDcValidateContainerPlacement() {
    setupChooseInput(specs(3, 3, 6), Collections.emptyList(),
        Collections.emptyList(), null);

    // Preferred d1 has 7 replicas and 3 racks, but 2 replicas are out of scope.
    ContainerPlacementStatus crossDc = policy.validateContainerPlacement(
        nodes(Arrays.asList(
            "d1-r1-n1", "d1-r1-n2", "d1-r1-n3",
            "d1-r2-n1", "d1-r2-n2",
            "d1-r3-n1", "d1-r3-n2",
            "d2-r1-n1", "d3-r1-n1")), 9);
    assertFalse(crossDc.isPolicySatisfied());
    assertEquals(3, crossDc.expectedPlacementCount());
    assertEquals(2, crossDc.misReplicationCount());
  }

  @Test
  public void testChooseDatanodesFavored() throws Exception {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);
    List<DatanodeDetails> usedNodes = dns("d1-r1-n1", "d1-r2-n1");
    List<DatanodeDetails> favoredNodes = dns("d1-r3-n1");

    // Favored node can be selected.
    List<DatanodeDetails> chosen = policy.chooseDatanodes(
        usedNodes, Collections.emptyList(), favoredNodes, 1, 0, 10);
    assertEquals(1, chosen.size());
    assertEquals(favoredNodes.get(0), chosen.get(0));
  }

  @Test
  public void testChooseDatanodesInsufficientSpace() throws Exception {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);
    List<DatanodeDetails> usedNodes = dns("d1-r1-n1", "d1-r2-n1");
    List<DatanodeDetails> favoredNodes = dns("d1-r3-n1");

    // Capacity constraint too high should fail.
    assertThrows(SCMException.class, () -> policy.chooseDatanodes(
        usedNodes, Collections.emptyList(), favoredNodes, 1,
        STORAGE_CAPACITY + 1, STORAGE_CAPACITY + 1));
  }

  @Test
  public void testChooseDatanodesInsufficientNodeCountThrows() {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(), Collections.emptyList(), null);
    List<DatanodeDetails> usedNodes = dns(
        "d1-r1-n1", "d1-r1-n2", "d1-r2-n1", "d1-r2-n2",
        "d1-r3-n1", "d1-r3-n2");
    List<DatanodeDetails> excludedNodes = dns(
        "d1-r1-n3", "d1-r1-n4", "d1-r1-n5", "d1-r1-n6",
        "d1-r2-n3", "d1-r2-n4", "d1-r2-n5", "d1-r2-n6",
        "d1-r3-n3", "d1-r3-n4", "d1-r3-n5", "d1-r3-n6");
    assertThrows(SCMException.class, () -> policy.chooseDatanodes(
        usedNodes, excludedNodes, null, 1, 0, 10));
  }

  @Test
  public void testReplicasToCopyToFixMisreplicationIncludesReplicasOutsidePreferredDc() {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);
    // 2 replica in DC2, will be select to move
    ContainerReplica r1 = replica(1, "d1-r1-n1");
    ContainerReplica r2 = replica(2, "d1-r1-n2");
    ContainerReplica r3 = replica(3, "d1-r2-n1");
    ContainerReplica r4 = replica(4, "d1-r2-n2");
    ContainerReplica r5 = replica(5, "d2-r1-n1");
    ContainerReplica r6 = replica(6, "d2-r2-n1");

    Map<ContainerReplica, Boolean> replicas = new LinkedHashMap<>();
    replicas.put(r1, true);
    replicas.put(r2, true);
    replicas.put(r3, true);
    replicas.put(r4, true);
    replicas.put(r5, true);
    replicas.put(r6, true);

    Set<ContainerReplica> toCopy = policy.replicasToCopyToFixMisreplication(replicas);

    assertTrue(toCopy.contains(r5));
    assertTrue(toCopy.contains(r6));
  }

  @Test
  public void testReplicasToCopyToFixMisreplicationSkipsUncopyableOutsidePreferredDc() {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);
    ContainerReplica inPreferred = replica(1, "d1-r1-n1");
    ContainerReplica outsideCopyable = replica(2, "d2-r1-n1");
    ContainerReplica outsideUncopyable = replica(3, "d2-r2-n1");

    Map<ContainerReplica, Boolean> replicas = new LinkedHashMap<>();
    replicas.put(inPreferred, true);
    replicas.put(replica(4, "d1-r2-n1"), true);
    replicas.put(replica(5, "d1-r3-n1"), true);
    replicas.put(outsideCopyable, true);
    replicas.put(outsideUncopyable, false);

    Set<ContainerReplica> toCopy = policy.replicasToCopyToFixMisreplication(replicas);

    assertTrue(toCopy.contains(outsideCopyable));
    assertFalse(toCopy.contains(outsideUncopyable));
  }

  @Test
  public void testReplicasToRemoveToFixOverreplicationPreferNonPreferredDc() {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);

    // replicaIndex=1 is over-replicated (4 copies, expected 3).
    // Preferred DC for rid=1 is d1 (3 copies in d1 vs 1 in d2).
    // Even though d1-r1 has more copies, DC-aware logic should still remove d2 first.
    ContainerReplica d1r1 = replica(1, "d1-r1-n1");
    ContainerReplica d1r1n2 = replica(1, "d1-r1-n2");
    ContainerReplica d1r2 = replica(1, "d1-r2-n1");
    ContainerReplica d2r1 = replica(1, "d2-r1-n1");

    for (int i = 0; i < 10; i++) {
      List<ContainerReplica> replicas =
          new ArrayList<>(Arrays.asList(d1r1, d1r1n2, d1r2, d2r1));
      Collections.shuffle(replicas);
      Set<ContainerReplica> toRemove =
          policy.replicasToRemoveToFixOverreplication(new HashSet<>(replicas), 3);
      assertEquals(1, toRemove.size());
      assertTrue(toRemove.contains(d2r1),
          "Should remove over-replicated copy from non-preferred DC first");
    }
  }

  /**
   * EC container with replicaIndex=1 duplicated across DCs.
   * Preferred DC is d1 (3 replicas in d1, 1 in d2).
   * The duplicate of replicaIndex=1 in d2 should be removed.
   *
   * Layout: idx=1 on d1-r1, idx=1 on d2-r1, idx=2 on d1-r2, idx=3 on d1-r3.
   */
  @Test
  public void testEcOverReplicationRemovesNonPreferredDcReplica() {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);

    ContainerReplica idx1InD1 = replica(1, "d1-r1-n1");
    ContainerReplica idx1InD2 = replica(1, "d2-r1-n1");
    ContainerReplica idx2InD1 = replica(2, "d1-r2-n1");
    ContainerReplica idx3InD1 = replica(3, "d1-r3-n1");

    for (int i = 0; i < 10; i++) {
      List<ContainerReplica> replicas =
          new ArrayList<>(Arrays.asList(idx1InD1, idx1InD2, idx2InD1, idx3InD1));
      Collections.shuffle(replicas);
      Set<ContainerReplica> toRemove =
          policy.replicasToRemoveToFixOverreplication(
              new HashSet<>(replicas), 1);
      assertEquals(1, toRemove.size());
      assertTrue(toRemove.contains(idx1InD2),
          "Should remove EC replicaIndex=1 duplicate from non-preferred DC");
    }
  }

  /**
   * EC container with two indexes each duplicated across DCs.
   * Preferred DC is d1 (3 unique indices in d1 vs 2 in d2).
   * Both d2 copies should be removed.
   */
  @Test
  public void testEcMultipleOverReplicatedIndexesAcrossDcs() {
    setupChooseInput(defaultNodeSpecs(), Collections.emptyList(),
        Collections.emptyList(), null);

    ContainerReplica idx1D1 = replica(1, "d1-r1-n1");
    ContainerReplica idx1D2 = replica(1, "d2-r1-n1");
    ContainerReplica idx2D1 = replica(2, "d1-r2-n1");
    ContainerReplica idx2D2 = replica(2, "d2-r2-n1");
    ContainerReplica idx3D1 = replica(3, "d1-r3-n1");

    for (int i = 0; i < 10; i++) {
      List<ContainerReplica> replicas = new ArrayList<>(
          Arrays.asList(idx1D1, idx1D2, idx2D1, idx2D2, idx3D1));
      Collections.shuffle(replicas);
      Set<ContainerReplica> toRemove =
          policy.replicasToRemoveToFixOverreplication(
              new HashSet<>(replicas), 1);
      assertEquals(2, toRemove.size());
      assertTrue(toRemove.contains(idx1D2),
          "replicaIndex=1 duplicate in d2 should be removed");
      assertTrue(toRemove.contains(idx2D2),
          "replicaIndex=2 duplicate in d2 should be removed");
    }
  }

  private void setupChooseInput(List<String> allNodeSpecs) {
    initializeClusterFromSpecs(allNodeSpecs);
  }

  private void setupChooseInput(List<String> allNodeSpecs, List<String> usedSpecs,
      List<String> excludedSpecs, List<String> favoredSpecs) {
    initializeClusterFromSpecs(allNodeSpecs);
  }

  private void initializeClusterFromSpecs(List<String> allNodeSpecs) {
    allDatanodes.clear();
    allDnInfos.clear();
    dnsByKey.clear();
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    for (String spec : allNodeSpecs) {
      NodeCoord coord = parseNodeSpec(spec);
      String key = key(coord.dc, coord.rack, coord.node);
      String location = "/d" + coord.dc + "/r" + coord.rack;
      DatanodeDetails dn = MockDatanodeDetails.createDatanodeDetails(
          "node-" + key, location);
      allDatanodes.add(dn);
      dnsByKey.put(key, dn);
      cluster.add(dn);

      DatanodeInfo dnInfo = new DatanodeInfo(
          dn, NodeStatus.inServiceHealthy(),
          UpgradeUtils.defaultVersionProto(),
          HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
      StorageReportProto storage = HddsTestUtils.createStorageReport(
          dnInfo.getID(), "/data-" + key, STORAGE_CAPACITY, 0, 90L, null);
      MetadataStorageReportProto meta = HddsTestUtils.createMetadataStorageReport(
          "/meta-" + key, STORAGE_CAPACITY, 0, 90L, null);
      dnInfo.updateStorageReports(new ArrayList<>(Collections.singletonList(storage)));
      dnInfo.updateMetaDataStorageReports(new ArrayList<>(Collections.singletonList(meta)));
      allDnInfos.add(dnInfo);
    }

    nodeManager = Mockito.mock(NodeManager.class);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(new ArrayList<>(allDatanodes));
    for (DatanodeInfo dnInfo : allDnInfos) {
      when(nodeManager.getNode(dnInfo.getID())).thenReturn(dnInfo);
    }
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(cluster);
    when(nodeManager.hasAvailableSpace(any(DatanodeInfo.class))).thenReturn(true);

    dataCenterManager = Mockito.mock(DataCenterManager.class);
    try {
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
    } catch (SCMException ex) {
      throw new RuntimeException("Failed to mock DataCenterManager#getShadow", ex);
    }
    policy = new SCMContainerPlacementDataCenterAwareRackScatter(
        nodeManager, dataCenterManager, conf, cluster, true, metrics);
  }

  private List<DatanodeDetails> nodes(List<String> specs) {
    List<DatanodeDetails> result = new ArrayList<>();
    for (String spec : specs) {
      String key = toInternalKey(spec);
      DatanodeDetails dn = dnsByKey.get(key);
      assertNotNull(dn, "Unknown node spec: " + spec + ", key=" + key);
      result.add(dn);
    }
    return result;
  }

  private List<DatanodeDetails> dns(String... specs) {
    return nodes(Arrays.asList(specs));
  }

  private List<String> defaultNodeSpecs() {
    return specs(3, 3, 6);
  }

  private List<String> specs(int dcCount, int racksPerDc, int nodesPerRack) {
    List<String> specs = new ArrayList<>();
    for (int dc = 1; dc <= dcCount; dc++) {
      for (int rack = 1; rack <= racksPerDc; rack++) {
        for (int node = 1; node <= nodesPerRack; node++) {
          specs.add("d" + dc + "-r" + rack + "-n" + node);
        }
      }
    }
    return specs;
  }

  private String toInternalKey(String spec) {
    NodeCoord coord = parseNodeSpec(spec);
    return key(coord.dc, coord.rack, coord.node);
  }

  private NodeCoord parseNodeSpec(String spec) {
    String[] parts = spec.split("-");
    if (parts.length != 3) {
      throw new IllegalArgumentException("Invalid node spec: " + spec);
    }
    if (!parts[0].startsWith("d") || !parts[1].startsWith("r") || !parts[2].startsWith("n")) {
      throw new IllegalArgumentException("Node spec must use dX-rY-nZ: " + spec);
    }
    int dc = Integer.parseInt(parts[0].substring(1));
    int rack = Integer.parseInt(parts[1].substring(1));
    int node = Integer.parseInt(parts[2].substring(1));
    return new NodeCoord(dc, rack, node);
  }

  private ContainerReplica replica(int replicaIndex, String dnKey) {
    return ContainerReplica.newBuilder()
        .setContainerID(ContainerID.valueOf(100L))
        .setContainerState(CLOSED)
        .setReplicaIndex(replicaIndex)
        .setDatanodeDetails(dnsByKey.get(toInternalKey(dnKey)))
        .build();
  }

  private String key(int dc, int rack, int node) {
    return "d" + dc + "-r" + rack + "-n" + node;
  }

  private void assertAllInDc(List<DatanodeDetails> nodes, String dcName) {
    Node dc = cluster.getNode("/" + dcName);
    assertNotNull(dc);
    assertTrue(nodes.stream().allMatch(n -> n.isDescendant(dc)));
  }

  private void assertNoOverlap(List<DatanodeDetails> selected, List<DatanodeDetails> existing) {
    Set<DatanodeID> selectedIds = selected.stream()
        .map(DatanodeDetails::getID)
        .collect(Collectors.toSet());
    assertTrue(existing.stream().noneMatch(d -> selectedIds.contains(d.getID())));
  }

  private int rackCount(List<DatanodeDetails> dns) {
    return (int) dns.stream()
        .map(dn -> cluster.getAncestor(dn, 1))
        .filter(node -> node != null)
        .distinct()
        .count();
  }

  private static final class NodeCoord {
    private final int dc;
    private final int rack;
    private final int node;

    private NodeCoord(int dc, int rack, int node) {
      this.dc = dc;
      this.rack = rack;
      this.node = node;
    }
  }
}
