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

package org.apache.hadoop.hdds.scm.container.balancer;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.IntToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.PlacementPolicyValidateProxy;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.MockNodeManager;
import org.apache.hadoop.hdds.scm.container.balancer.dcflow.ContainerBalancerTaskDcFlow;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManager;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.ContainerPlacementPolicyFactory;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDcFlow;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementMetrics;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementRackAware;
import org.apache.hadoop.hdds.scm.container.placement.metrics.SCMNodeStat;
import org.apache.hadoop.hdds.scm.container.replication.ContainerHealthResult;
import org.apache.hadoop.hdds.scm.container.replication.ReplicationManager;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMServiceManager;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManager;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeUsageInfo;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.ozone.OzoneConsts;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ContainerBalancerTaskDcFlow}, which migrates containers
 * from a source data center to a target data center.
 */
public class TestContainerBalancerTaskDcFlow {

  private static final long STORAGE_UNIT = OzoneConsts.GB;
  private static final int DATA_CENTERS = 3;
  private static final int NODES_PER_DATA_CENTER = 4;
  private static final int NODES_PER_RACK = 2;
  private static final int CONTAINERS_PER_DATA_CENTER = 4;
  private static final String SOURCE_DC = "dc0";
  private static final String TARGET_DC = "dc2";
  private static final NodeSchema[] DC_SCHEMAS = {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};

  private final List<DatanodeUsageInfo> nodes = new ArrayList<>();
  private final Map<ContainerID, ContainerInfo> cidToInfoMap = new HashMap<>();
  private final Map<ContainerID, Set<ContainerReplica>> cidToReplicasMap = new HashMap<>();
  private StorageContainerManager scm;
  private MoveManager moveManager;
  private ContainerBalancerConfiguration balancerConfiguration;
  private PlacementPolicy dcFlowPlacementPolicy;

  /**
   * Creates a cluster of three data centers with two racks of two datanodes
   * each, where every datanode has the given used space out of 100 units, and
   * every data center hosts its own containers.
   */
  private void setup(IntToLongFunction usedUnitsOfNode) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC, SOURCE_DC);
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC, TARGET_DC);
    conf.setClass(OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY, SCMContainerPlacementDcFlow.class, PlacementPolicy.class);
    NodeSchemaManager.getInstance().init(DC_SCHEMAS, true);
    NetworkTopology clusterMap = new NetworkTopologyImpl(NodeSchemaManager.getInstance());

    Map<DatanodeUsageInfo, Set<ContainerID>> datanodeToContainersMap = new HashMap<>();
    for (int i = 0; i < DATA_CENTERS * NODES_PER_DATA_CENTER; i++) {
      DatanodeDetails datanode = MockDatanodeDetails.createDatanodeDetails("node" + i,
          "/dc" + (i / NODES_PER_DATA_CENTER) + "/rack" + (i % NODES_PER_DATA_CENTER / NODES_PER_RACK));
      long used = usedUnitsOfNode.applyAsLong(i) * STORAGE_UNIT;
      DatanodeUsageInfo usageInfo = new DatanodeUsageInfo(datanode,
          new SCMNodeStat(100 * STORAGE_UNIT, used, 100 * STORAGE_UNIT - used, 0, 0, 0));
      nodes.add(usageInfo);
      datanodeToContainersMap.put(usageInfo, new HashSet<>());
    }

    // each container has three replicas spread over both racks of its data center
    for (int dc = 0; dc < DATA_CENTERS; dc++) {
      for (int k = 0; k < CONTAINERS_PER_DATA_CENTER; k++) {
        ContainerInfo container = new ContainerInfo.Builder()
            .setContainerID(dc * CONTAINERS_PER_DATA_CENTER + k + 1)
            .setState(HddsProtos.LifeCycleState.CLOSED)
            .setOwner("TestContainerBalancerTaskDcFlow")
            .setUsedBytes(STORAGE_UNIT)
            .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE))
            .build();
        Set<ContainerReplica> replicas = new HashSet<>();
        for (int r = 0; r < 3; r++) {
          DatanodeUsageInfo node = nodes.get(dc * NODES_PER_DATA_CENTER + (k + r) % NODES_PER_DATA_CENTER);
          replicas.add(ContainerReplica.newBuilder()
              .setContainerID(container.containerID())
              .setContainerState(ContainerReplicaProto.State.CLOSED)
              .setDatanodeDetails(node.getDatanodeDetails())
              .setOriginNodeId(node.getDatanodeDetails().getID())
              .setSequenceId(1000L)
              .setBytesUsed(container.getUsedBytes())
              .build());
          datanodeToContainersMap.get(node).add(container.containerID());
        }
        cidToInfoMap.put(container.containerID(), container);
        cidToReplicasMap.put(container.containerID(), replicas);
      }
    }

    MockNodeManager nodeManager = new MockNodeManager(datanodeToContainersMap, clusterMap) {
      @Override
      public Boolean isNodeRegistered(DatanodeDetails datanodeDetails) {
        // MockNodeManager only finds registered datanodes in the default rack
        return nodes.stream().anyMatch(node -> node.getDatanodeDetails().equals(datanodeDetails));
      }
    };
    // MockNodeManager resets the schema of the shared NodeSchemaManager
    NodeSchemaManager.getInstance().init(DC_SCHEMAS, true);
    dcFlowPlacementPolicy = ContainerPlacementPolicyFactory.getPolicy(conf, nodeManager, clusterMap, true,
        SCMContainerPlacementMetrics.create());
    PlacementPolicy ecPlacementPolicy = ContainerPlacementPolicyFactory.getECPolicy(conf, nodeManager, clusterMap,
        true, SCMContainerPlacementMetrics.create());

    ContainerManager containerManager = mock(ContainerManager.class);
    when(containerManager.getContainer(any(ContainerID.class)))
        .thenAnswer(invocation -> cidToInfoMap.get(invocation.getArgument(0, ContainerID.class)));
    when(containerManager.getContainerReplicas(any(ContainerID.class)))
        .thenAnswer(invocation -> cidToReplicasMap.get(invocation.getArgument(0, ContainerID.class)));

    ReplicationManager replicationManager = mock(ReplicationManager.class);
    when(replicationManager.getConfig()).thenReturn(new ReplicationManager.ReplicationManagerConfiguration());
    when(replicationManager.getClock()).thenReturn(Clock.system(ZoneId.systemDefault()));
    when(replicationManager.getContainerReplicationHealth(any(ContainerInfo.class), anySet()))
        .thenAnswer(invocation -> new ContainerHealthResult.HealthyResult(invocation.getArgument(0)));

    moveManager = mock(MoveManager.class);
    when(moveManager.move(any(ContainerID.class), any(DatanodeDetails.class), any(DatanodeDetails.class)))
        .thenReturn(CompletableFuture.completedFuture(MoveManager.MoveResult.COMPLETED));

    StatefulServiceStateManager serviceStateManager = mock(StatefulServiceStateManager.class);
    when(serviceStateManager.readConfiguration(anyString())).thenReturn(null);

    scm = mock(StorageContainerManager.class);
    when(scm.getConfiguration()).thenReturn(conf);
    when(scm.getScmNodeManager()).thenReturn(nodeManager);
    when(scm.getClusterMap()).thenReturn(clusterMap);
    when(scm.getContainerManager()).thenReturn(containerManager);
    when(scm.getReplicationManager()).thenReturn(replicationManager);
    when(scm.getMoveManager()).thenReturn(moveManager);
    when(scm.getContainerPlacementPolicy()).thenReturn(dcFlowPlacementPolicy);
    when(scm.getPlacementPolicyValidateProxy())
        .thenReturn(new PlacementPolicyValidateProxy(dcFlowPlacementPolicy, ecPlacementPolicy));
    when(scm.getScmContext()).thenReturn(SCMContext.emptyContext());
    when(scm.getEventQueue()).thenReturn(mock(EventPublisher.class));
    when(scm.getStatefulServiceStateManager()).thenReturn(serviceStateManager);
    when(scm.getSCMServiceManager()).thenReturn(mock(SCMServiceManager.class));

    balancerConfiguration = conf.getObject(ContainerBalancerConfiguration.class);
    balancerConfiguration.setThreshold(10);
    balancerConfiguration.setIterations(1);
    balancerConfiguration.setMaxDatanodesPercentageToInvolvePerIteration(100);
    balancerConfiguration.setMaxSizeToMovePerIteration(50 * STORAGE_UNIT);
    balancerConfiguration.setMaxSizeEnteringTarget(50 * STORAGE_UNIT);
  }

  private void setupBalancedCluster() throws Exception {
    setup(i -> 50);
  }

  private ContainerBalancerTask runTask(boolean dcFlow) {
    ContainerBalancer containerBalancer = new ContainerBalancer(scm);
    ContainerBalancerTask task = dcFlow
        ? new ContainerBalancerTaskDcFlow(scm, 0, containerBalancer, containerBalancer.getMetrics(),
            balancerConfiguration, false, (SCMContainerPlacementDcFlow) dcFlowPlacementPolicy)
        : new ContainerBalancerTask(scm, 0, containerBalancer, containerBalancer.getMetrics(),
            balancerConfiguration, false);
    task.run();
    return task;
  }

  private static Set<String> dataCentersOf(Iterable<DatanodeDetails> datanodes) {
    Set<String> dataCenters = new HashSet<>();
    datanodes.forEach(dn -> dataCenters.add(dn.getNetworkLocation().split("/")[1]));
    return dataCenters;
  }

  private Set<ContainerID> containersOf(String dataCenter) {
    int dc = Integer.parseInt(dataCenter.substring(2));
    return IntStream.rangeClosed(dc * CONTAINERS_PER_DATA_CENTER + 1, (dc + 1) * CONTAINERS_PER_DATA_CENTER)
        .mapToObj(ContainerID::valueOf)
        .collect(Collectors.toSet());
  }

  @Test
  public void createsDcFlowTaskOnlyForDcFlowPlacementPolicy() throws Exception {
    setupBalancedCluster();
    ContainerBalancer containerBalancer = new ContainerBalancer(scm);
    assertThat(containerBalancer.createTask(0, false)).isInstanceOf(ContainerBalancerTaskDcFlow.class);

    when(scm.getContainerPlacementPolicy()).thenReturn(mock(SCMContainerPlacementRackAware.class));
    assertThat(containerBalancer.createTask(0, false)).isExactlyInstanceOf(ContainerBalancerTask.class);
  }

  @Test
  public void movesAllContainersFromSourceToTargetDataCenter() throws Exception {
    setupBalancedCluster();
    ContainerBalancerTask task = runTask(true);

    assertThat(task.getIterationResult()).isEqualTo(ContainerBalancerTask.IterationResult.ITERATION_COMPLETED);
    assertThat(task.getContainerToSourceMap().keySet()).isEqualTo(containersOf(SOURCE_DC));
    assertThat(dataCentersOf(task.getContainerToSourceMap().values())).containsExactly(SOURCE_DC);
    assertThat(dataCentersOf(task.getContainerToTargetMap().values())).containsExactly(TARGET_DC);
    task.getContainerToTargetMap().forEach((container, target) -> assertThat(cidToReplicasMap.get(container))
        .noneMatch(replica -> replica.getDatanodeDetails().equals(target)));
    verify(moveManager, times(CONTAINERS_PER_DATA_CENTER))
        .move(any(ContainerID.class), any(DatanodeDetails.class), any(DatanodeDetails.class));
  }

  @Test
  public void regularTaskDoesNotMoveContainersInBalancedCluster() throws Exception {
    setupBalancedCluster();
    ContainerBalancerTask task = runTask(false);

    assertThat(task.getContainerToSourceMap()).isEmpty();
    assertThat(task.getStopReason()).isEqualTo(ContainerBalancerStopReason.INITIALIZATION_FAILED.name());
    assertThat(task.getStopMessage()).contains(ContainerBalancerStopReason.INIT_NO_UNBALANCED_DATANODES);
    verify(moveManager, never()).move(any(ContainerID.class), any(DatanodeDetails.class), any(DatanodeDetails.class));
  }

  @Test
  public void doesNotMoveOpenOrExcludedContainers() throws Exception {
    setupBalancedCluster();
    cidToInfoMap.get(ContainerID.valueOf(1)).setState(HddsProtos.LifeCycleState.OPEN);
    balancerConfiguration.setExcludeContainers("2");
    ContainerBalancerTask task = runTask(true);

    assertThat(task.getContainerToSourceMap().keySet())
        .containsExactlyInAnyOrder(ContainerID.valueOf(3), ContainerID.valueOf(4));
  }

  @Test
  public void skipsMovesBlockedByDrReplication() throws Exception {
    setupBalancedCluster();
    SCMDRReplicationManager drReplicationManager = mock(SCMDRReplicationManager.class);
    when(drReplicationManager.canMoveReplica(any(), any(), any())).thenReturn(false);
    when(scm.getScmDRReplicationManager()).thenReturn(drReplicationManager);
    ContainerBalancerTask task = runTask(true);

    verify(drReplicationManager, atLeastOnce()).canMoveReplica(any(), any(), any());
    assertThat(task.getContainerToSourceMap()).isEmpty();
    assertThat(task.getIterationResult()).isEqualTo(ContainerBalancerTask.IterationResult.CAN_NOT_BALANCE_ANY_MORE);
    verify(moveManager, never()).move(any(ContainerID.class), any(DatanodeDetails.class), any(DatanodeDetails.class));
  }

  @Test
  public void stopsWhenSourceDataCenterHasNoDatanodeToBalance() throws Exception {
    setupBalancedCluster();
    balancerConfiguration.setExcludeNodes(IntStream.range(0, NODES_PER_DATA_CENTER)
        .mapToObj(i -> nodes.get(i).getDatanodeDetails().getHostName())
        .collect(Collectors.joining(",")));
    ContainerBalancerTask task = runTask(true);

    assertThat(task.getContainerToSourceMap()).isEmpty();
    assertThat(task.getStopReason()).isEqualTo(ContainerBalancerStopReason.INITIALIZATION_FAILED.name());
    assertThat(task.getStopMessage()).contains("0 Datanodes in source data center " + SOURCE_DC);
  }

  @Test
  public void regularTaskBalancesOnlyIncludedDataCenters() throws Exception {
    // dc0 node0 and dc1 node4 are over-utilized, dc1 node7 is under-utilized
    setup(i -> i == 0 ? 95 : i == 4 ? 90 : i == 7 ? 10 : 50);
    balancerConfiguration.setIncludeDataCenters("dc1");
    ContainerBalancerTask task = runTask(false);

    assertThat(task.getContainerToSourceMap()).isNotEmpty();
    assertThat(task.getContainerToSourceMap().values()).containsOnly(nodes.get(4).getDatanodeDetails());
    assertThat(task.getContainerToTargetMap().values()).containsOnly(nodes.get(7).getDatanodeDetails());
  }
}
