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

package org.apache.hadoop.hdds.scm.dc;

import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.apache.ozone.test.MetricsAsserts.assertCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeOperationalState;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeState;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.dc.DataCenterAutoShadowMonitor.DataCenterNodeStats;
import org.apache.hadoop.hdds.scm.dc.DataCenterAutoShadowMonitor.Decision;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMServiceManager;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.junit.jupiter.api.Test;

class TestDataCenterAutoShadowMonitor {

  @Test
  void roundsTriggerCountUpAndRequiresAtLeastOneUnavailableNode() {
    Map<String, DataCenterNodeStats> stats = new LinkedHashMap<>();
    stats.put("dcA", new DataCenterNodeStats(4, 1));
    stats.put("dcB", new DataCenterNodeStats(60, 5));

    Decision decision = DataCenterAutoShadowMonitor.evaluate(stats,
        Collections.emptySet(), Collections.emptySet(), 10);

    assertThat(decision.getStats().get("dcA").getTriggerCount()).isEqualTo(1);
    assertThat(decision.getAutoShadowDataCenters()).containsExactly("dcA");

    Map<String, DataCenterNodeStats> thirtyPercentStats =
        new LinkedHashMap<>();
    thirtyPercentStats.put("dcB", new DataCenterNodeStats(60, 18));
    thirtyPercentStats.put("dcA", new DataCenterNodeStats(80, 0));
    Decision thirtyPercent = DataCenterAutoShadowMonitor.evaluate(
        thirtyPercentStats, Collections.emptySet(), Collections.emptySet(), 30);
    assertThat(thirtyPercent.getStats().get("dcB").getTriggerCount())
        .isEqualTo(18);
    assertThat(thirtyPercent.getAutoShadowDataCenters())
        .containsExactly("dcB");
  }

  @Test
  void classifiesUnavailableAndExcludedNodeStates() {
    assertThat(DataCenterAutoShadowMonitor.isEligible(NodeStatus.valueOf(
        NodeOperationalState.DECOMMISSIONING, NodeState.HEALTHY))).isFalse();
    assertThat(DataCenterAutoShadowMonitor.isEligible(NodeStatus.valueOf(
        NodeOperationalState.DECOMMISSIONED, NodeState.DEAD))).isFalse();
    assertThat(DataCenterAutoShadowMonitor.isUnavailable(NodeStatus.valueOf(
        NodeOperationalState.IN_SERVICE, NodeState.STALE))).isTrue();
    assertThat(DataCenterAutoShadowMonitor.isUnavailable(NodeStatus.valueOf(
        NodeOperationalState.IN_SERVICE, NodeState.DEAD))).isTrue();
    assertThat(DataCenterAutoShadowMonitor.isUnavailable(NodeStatus.valueOf(
        NodeOperationalState.ENTERING_MAINTENANCE,
        NodeState.HEALTHY))).isTrue();
    assertThat(DataCenterAutoShadowMonitor.isUnavailable(NodeStatus.valueOf(
        NodeOperationalState.IN_MAINTENANCE, NodeState.HEALTHY))).isTrue();
    assertThat(DataCenterAutoShadowMonitor.isUnavailable(NodeStatus.valueOf(
        NodeOperationalState.IN_SERVICE, NodeState.HEALTHY))).isFalse();
  }

  @Test
  void suppressesShadowingAllCurrentlyAvailableDataCenters() {
    Map<String, DataCenterNodeStats> stats = new LinkedHashMap<>();
    stats.put("dcA", new DataCenterNodeStats(80, 24));
    stats.put("dcB", new DataCenterNodeStats(60, 18));

    Decision decision = DataCenterAutoShadowMonitor.evaluate(stats,
        Collections.emptySet(), Collections.emptySet(), 30);

    assertThat(decision.isLastDataCenterSafetySuppressed()).isTrue();
    assertThat(decision.getAutoShadowDataCenters()).isEmpty();
  }

  @Test
  void recordsAutomaticOwnershipForBreachedManualShadow() {
    Map<String, DataCenterNodeStats> stats = new LinkedHashMap<>();
    stats.put("dcA", new DataCenterNodeStats(80, 24));
    stats.put("dcB", new DataCenterNodeStats(60, 18));
    Set<String> effectiveShadow = Collections.singleton("dcA");

    Decision decision = DataCenterAutoShadowMonitor.evaluate(stats,
        effectiveShadow, Collections.emptySet(), 30);

    assertThat(decision.isLastDataCenterSafetySuppressed()).isTrue();
    assertThat(decision.getAutoShadowDataCenters()).containsExactly("dcA");
    assertThat(decision.getSuppressedDataCenters()).containsExactly("dcB");
  }

  @Test
  void ignoresAlreadyAutomaticShadowDataCenters() {
    Map<String, DataCenterNodeStats> stats = new LinkedHashMap<>();
    stats.put("dcA", new DataCenterNodeStats(80, 24));
    stats.put("dcB", new DataCenterNodeStats(60, 0));

    Decision decision = DataCenterAutoShadowMonitor.evaluate(stats,
        Collections.singleton("dcA"), Collections.singleton("dcA"), 30);

    assertThat(decision.getAutoShadowDataCenters()).isEmpty();
    assertThat(decision.getSuppressedDataCenters()).isEmpty();
    assertThat(decision.isLastDataCenterSafetySuppressed()).isFalse();
    assertThat(decision.getStats().keySet()).containsExactlyElementsOf(
        Arrays.asList("dcA", "dcB"));
  }

  @Test
  void appliesAutomaticShadowFromScmNodeStates() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1Dead = createDatanodeInfo("/dc1/rack1");
    DatanodeInfo dc1Healthy = createDatanodeInfo("/dc1/rack2");
    DatanodeInfo dc2Healthy1 = createDatanodeInfo("/dc2/rack1");
    DatanodeInfo dc2Healthy2 = createDatanodeInfo("/dc2/rack2");
    List<DatanodeInfo> datanodes = Arrays.asList(
        dc1Dead, dc1Healthy, dc2Healthy1, dc2Healthy2);
    datanodes.forEach(topology::add);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    SCMServiceManager serviceManager = mock(SCMServiceManager.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(serviceManager);
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.emptyList());
      when(dataCenterManager.addAutoShadow(
          Collections.singletonList("dc1"),
          new LinkedHashSet<>(Arrays.asList("dc1", "dc2"))))
          .thenReturn(DataCenterManager.AutoShadowResult.empty());
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(datanodes);
      when(nodeManager.getNodeStatus(dc1Dead))
          .thenReturn(NodeStatus.inServiceDead());
      when(nodeManager.getNodeStatus(dc1Healthy))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getNodeStatus(dc2Healthy1))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getNodeStatus(dc2Healthy2))
          .thenReturn(NodeStatus.inServiceHealthy());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      config.setUnavailablePercentage(50);
      DataCenterAutoShadowMonitor monitor =
          new DataCenterAutoShadowMonitor(scm, dataCenterManager, config);

      monitor.evaluateAndApply();

      verify(dataCenterManager).addAutoShadow(
          Collections.singletonList("dc1"),
          new LinkedHashSet<>(Arrays.asList("dc1", "dc2")));
    } finally {
      metrics.unregister();
    }
  }

  @Test
  void statusChangeStartsMonitorThread() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1 = createDatanodeInfo("/dc1/rack1");
    DatanodeInfo dc2 = createDatanodeInfo("/dc2/rack1");
    topology.add(dc1);
    topology.add(dc2);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    CountDownLatch reconciled = new CountDownLatch(1);
    DataCenterAutoShadowMonitor monitor = null;
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(
          mock(SCMServiceManager.class));
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.emptyList());
      when(dataCenterManager.reconcileAutoShadowPipelines())
          .thenAnswer(ignored -> {
            reconciled.countDown();
            return 0;
          });
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(Arrays.asList(dc1, dc2));
      when(nodeManager.getNodeStatus(dc1))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getNodeStatus(dc2))
          .thenReturn(NodeStatus.inServiceHealthy());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      monitor = new DataCenterAutoShadowMonitor(
          scm, dataCenterManager, config);

      monitor.notifyStatusChanged();

      assertThat(reconciled.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      if (monitor != null) {
        monitor.stop();
      }
      metrics.unregister();
    }
  }

  @Test
  void reconfigurationWakesSleepingMonitor() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1 = createDatanodeInfo("/dc1/rack1");
    DatanodeInfo dc2 = createDatanodeInfo("/dc2/rack1");
    topology.add(dc1);
    topology.add(dc2);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    CountDownLatch firstEvaluation = new CountDownLatch(1);
    CountDownLatch secondEvaluation = new CountDownLatch(1);
    DataCenterAutoShadowMonitor monitor = null;
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(
          mock(SCMServiceManager.class));
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.emptyList());
      when(dataCenterManager.reconcileAutoShadowPipelines())
          .thenAnswer(ignored -> {
            if (firstEvaluation.getCount() > 0) {
              firstEvaluation.countDown();
            } else {
              secondEvaluation.countDown();
            }
            return 0;
          });
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(Arrays.asList(dc1, dc2));
      when(nodeManager.getNodeStatus(dc1))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getNodeStatus(dc2))
          .thenReturn(NodeStatus.inServiceHealthy());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      config.setReconciliationInterval(Duration.ofDays(1));
      monitor = new DataCenterAutoShadowMonitor(
          scm, dataCenterManager, config);
      monitor.start();
      assertThat(firstEvaluation.await(5, TimeUnit.SECONDS)).isTrue();

      config.reconfigureProperty(
          "hdds.scm.dc.auto.shadow.unavailable.percentage", "31");

      assertThat(secondEvaluation.await(1, TimeUnit.SECONDS)).isTrue();
    } finally {
      if (monitor != null) {
        monitor.stop();
      }
      metrics.unregister();
    }
  }

  @Test
  void statusChangeDoesNotWaitForEvaluation() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1 = createDatanodeInfo("/dc1/rack1");
    DatanodeInfo dc2 = createDatanodeInfo("/dc2/rack1");
    topology.add(dc1);
    topology.add(dc2);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    CountDownLatch evaluationStarted = new CountDownLatch(1);
    CountDownLatch releaseEvaluation = new CountDownLatch(1);
    ExecutorService notificationCaller = Executors.newSingleThreadExecutor();
    DataCenterAutoShadowMonitor monitor = null;
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(
          mock(SCMServiceManager.class));
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.emptyList());
      when(dataCenterManager.reconcileAutoShadowPipelines())
          .thenAnswer(ignored -> {
            evaluationStarted.countDown();
            assertThat(releaseEvaluation.await(5, TimeUnit.SECONDS)).isTrue();
            return 0;
          });
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(Arrays.asList(dc1, dc2));
      when(nodeManager.getNodeStatus(dc1))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getNodeStatus(dc2))
          .thenReturn(NodeStatus.inServiceHealthy());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      monitor = new DataCenterAutoShadowMonitor(
          scm, dataCenterManager, config);
      DataCenterAutoShadowMonitor monitorToNotify = monitor;

      Future<?> notification = notificationCaller.submit(
          monitorToNotify::notifyStatusChanged);

      assertThat(evaluationStarted.await(5, TimeUnit.SECONDS)).isTrue();
      notification.get(1, TimeUnit.SECONDS);
    } finally {
      releaseEvaluation.countDown();
      notificationCaller.shutdownNow();
      if (monitor != null) {
        monitor.stop();
      }
      metrics.unregister();
    }
  }

  @Test
  void shutdownDoesNotBlockStatusChangeWhileWaitingForEvaluation()
      throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1 = createDatanodeInfo("/dc1/rack1");
    DatanodeInfo dc2 = createDatanodeInfo("/dc2/rack1");
    topology.add(dc1);
    topology.add(dc2);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    CountDownLatch evaluationStarted = new CountDownLatch(1);
    CountDownLatch evaluationInterrupted = new CountDownLatch(1);
    CountDownLatch releaseEvaluation = new CountDownLatch(1);
    CountDownLatch stopCompleted = new CountDownLatch(1);
    CountDownLatch notificationCompleted = new CountDownLatch(1);
    ExecutorService stopCaller = Executors.newFixedThreadPool(2);
    DataCenterAutoShadowMonitor monitor = null;
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(
          mock(SCMServiceManager.class));
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.emptyList());
      when(dataCenterManager.reconcileAutoShadowPipelines())
          .thenAnswer(ignored -> {
            evaluationStarted.countDown();
            while (releaseEvaluation.getCount() > 0) {
              try {
                releaseEvaluation.await();
              } catch (InterruptedException ex) {
                evaluationInterrupted.countDown();
                // Keep the evaluation active until the dependency returns.
              }
            }
            return 0;
          });
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(Arrays.asList(dc1, dc2));
      when(nodeManager.getNodeStatus(dc1))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getNodeStatus(dc2))
          .thenReturn(NodeStatus.inServiceHealthy());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      monitor = new DataCenterAutoShadowMonitor(
          scm, dataCenterManager, config);
      monitor.notifyStatusChanged();
      assertThat(evaluationStarted.await(5, TimeUnit.SECONDS)).isTrue();

      DataCenterAutoShadowMonitor monitorToStop = monitor;
      Future<?> stop = stopCaller.submit(() -> {
        monitorToStop.shutdown();
        stopCompleted.countDown();
      });

      assertThat(evaluationInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(stopCompleted.await(200, TimeUnit.MILLISECONDS)).isFalse();
      Future<?> notification = stopCaller.submit(() -> {
        try {
          monitorToStop.notifyStatusChanged();
        } finally {
          notificationCompleted.countDown();
        }
      });
      assertThat(notificationCompleted.await(1, TimeUnit.SECONDS)).isTrue();
      notification.get(1, TimeUnit.SECONDS);
      releaseEvaluation.countDown();
      stop.get(5, TimeUnit.SECONDS);
      assertThat(stopCompleted.getCount()).isZero();
      verify(dataCenterManager).reconcileAutoShadowPipelines();
    } finally {
      releaseEvaluation.countDown();
      stopCaller.shutdownNow();
      if (monitor != null) {
        monitor.shutdown();
      }
      metrics.unregister();
    }
  }

  @Test
  void reconcilesExistingAutomaticShadowWithOneEligibleDataCenter()
      throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1 = createDatanodeInfo("/dc1/rack1");
    topology.add(dc1);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(
          mock(SCMServiceManager.class));
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow())
          .thenReturn(Collections.singletonList("dc1"));
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.singletonList("dc1"));
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(Collections.singletonList(dc1));
      when(nodeManager.getNodeStatus(dc1))
          .thenReturn(NodeStatus.inServiceHealthy());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      DataCenterAutoShadowMonitor monitor =
          new DataCenterAutoShadowMonitor(scm, dataCenterManager, config);

      monitor.evaluateAndApply();

      verify(dataCenterManager).reconcileAutoShadowPipelines();
    } finally {
      metrics.unregister();
    }
  }

  @Test
  void doesNotRecordSuppressionWithOneEligibleDataCenter() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeInfo dc1 = createDatanodeInfo("/dc1/rack1");
    topology.add(dc1);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    NodeManager nodeManager = mock(NodeManager.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    DataCenterManager dataCenterManager = mock(DataCenterManager.class);
    DataCenterAutoShadowMetrics metrics =
        DataCenterAutoShadowMetrics.create();
    try {
      when(scm.getScmContext()).thenReturn(scmContext);
      when(scm.getSCMServiceManager()).thenReturn(
          mock(SCMServiceManager.class));
      when(scm.getScmNodeManager()).thenReturn(nodeManager);
      when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
      when(scmContext.isLeaderReady()).thenReturn(true);
      when(scmContext.isInSafeMode()).thenReturn(false);
      when(placementPolicy.supportDR()).thenReturn(true);
      when(dataCenterManager.isInitialized()).thenReturn(true);
      when(dataCenterManager.getAutoShadowMetrics()).thenReturn(metrics);
      when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
      when(dataCenterManager.getAutoShadow())
          .thenReturn(Collections.emptyList());
      when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
      when(nodeManager.getAllNodes()).thenReturn(Collections.singletonList(dc1));
      when(nodeManager.getNodeStatus(dc1))
          .thenReturn(NodeStatus.inServiceDead());

      DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
      config.setEnabled(true);
      DataCenterAutoShadowMonitor monitor =
          new DataCenterAutoShadowMonitor(scm, dataCenterManager, config);

      monitor.evaluateAndApply();

      assertCounter("LastDataCenterSafetySuppressions", 0L,
          getMetrics(metrics));
    } finally {
      metrics.unregister();
    }
  }

  private static DatanodeInfo createDatanodeInfo(String networkLocation) {
    return new DatanodeInfo(MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), networkLocation),
        NodeStatus.inServiceHealthy(), UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
  }
}
