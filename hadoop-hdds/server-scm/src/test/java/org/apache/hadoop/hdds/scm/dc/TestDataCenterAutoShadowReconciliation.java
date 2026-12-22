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
import static org.apache.hadoop.hdds.scm.net.NetConstants.REGION_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMServiceManager;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManager;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineManager;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestDataCenterAutoShadowReconciliation {
  private final List<Pipeline> pipelines = new ArrayList<>();
  private NetworkTopology topology;
  private DatanodeInfo dc1Datanode;
  private NodeManager nodeManager;
  private PipelineManager pipelineManager;
  private DataCenterManager dataCenterManager;
  private DataCenterAutoShadowConfig config;
  private DataCenterAutoShadowMonitor monitor;

  @BeforeEach
  void setup() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    topology = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    dc1Datanode = new DatanodeInfo(
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack1"),
        NodeStatus.inServiceStale(), UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    DatanodeInfo dc2Datanode = new DatanodeInfo(
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1"),
        NodeStatus.inServiceHealthy(), UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    List<DatanodeInfo> datanodes = Arrays.asList(dc1Datanode, dc2Datanode);
    datanodes.forEach(topology::add);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMContext scmContext = mock(SCMContext.class);
    PlacementPolicy placementPolicy = mock(PlacementPolicy.class);
    nodeManager = mock(NodeManager.class);
    pipelineManager = mock(PipelineManager.class);
    when(scm.getScmContext()).thenReturn(scmContext);
    when(scm.getSCMServiceManager()).thenReturn(mock(SCMServiceManager.class));
    when(scm.getStatefulServiceStateManager()).thenReturn(mock(StatefulServiceStateManager.class));
    when(scm.getScmNodeManager()).thenReturn(nodeManager);
    when(scm.getPipelineManager()).thenReturn(pipelineManager);
    when(scm.getContainerPlacementPolicy()).thenReturn(placementPolicy);
    when(scmContext.isLeaderReady()).thenReturn(true);
    when(placementPolicy.supportDR()).thenReturn(true);
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
    when(nodeManager.getAllNodes()).thenReturn(datanodes);
    when(nodeManager.getNodeStatus(dc1Datanode)).thenReturn(NodeStatus.inServiceStale());
    when(nodeManager.getNodeStatus(dc2Datanode)).thenReturn(NodeStatus.inServiceHealthy());
    when(pipelineManager.closePipelines(any())).thenAnswer(invocation -> {
      Predicate<Pipeline> predicate = invocation.getArgument(0);
      int before = pipelines.size();
      pipelines.removeIf(predicate);
      return before - pipelines.size();
    });

    dataCenterManager = new DataCenterManager(scm);
    dataCenterManager.start();
    config = new DataCenterAutoShadowConfig();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofDays(1));
    monitor = new DataCenterAutoShadowMonitor(scm, dataCenterManager, config);

    monitor.evaluateAndApply();
    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1");
  }

  @AfterEach
  void cleanup() {
    if (monitor != null) {
      monitor.shutdown();
    }
    if (dataCenterManager != null) {
      dataCenterManager.stop();
    }
  }

  @Test
  void retainsAutomaticShadowWhenDataCenterDisappearsFromTopology() throws Exception {
    when(nodeManager.getNodeStatus(dc1Datanode)).thenReturn(NodeStatus.inServiceDead());
    // DeadNodeHandler removes dead nodes from topology, not from node records.
    topology.remove(dc1Datanode);
    assertThat(topology.getNode("/dc1")).isNull();
    assertThat(nodeManager.getAllNodes()).contains(dc1Datanode);

    assertThatCode(monitor::evaluateAndApply).doesNotThrowAnyException();

    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1");
    assertThat(dataCenterManager.getShadow()).containsExactly("dc1");

    topology.add(dc1Datanode);
    when(nodeManager.getNodeStatus(dc1Datanode)).thenReturn(NodeStatus.inServiceHealthy());
    monitor.evaluateAndApply();

    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1");
    assertThat(dataCenterManager.getShadow()).containsExactly("dc1");
  }

  @Test
  void closesLeftoverPipelinesForMissingDataCenterWithoutMatchingOtherLocations() throws Exception {
    newPipeline("/dc1/rack1");
    Pipeline dc2Pipeline = newPipeline("/dc2/rack1");
    Pipeline similarName = newPipeline("/dc1Backup/rack1");
    Pipeline sameRackName = newPipeline("/dc2/dc1");
    topology.remove(dc1Datanode);

    assertThat(dataCenterManager.reconcileAutoShadowPipelines()).isEqualTo(1);

    assertThat(pipelines).containsExactly(dc2Pipeline, similarName, sameRackName);
    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1");
  }

  @Test
  void reconcilesAutomaticShadowWhenTopologyIsEmpty() throws Exception {
    nodeManager.getAllNodes().forEach(topology::remove);
    newPipeline("/dc1/rack1");

    monitor.evaluateAndApply();

    assertThat(pipelines).isEmpty();
    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1");
  }

  @Test
  void reconcilesOtherShadowedDataCentersWhenOneDisappears() throws Exception {
    topology.add(MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/Other/rack1"));
    dataCenterManager.addAutoShadow(Collections.singletonList("dc2"));
    newPipeline("/dc1/rack1");
    newPipeline("/dc2/rack1");
    Pipeline otherPipeline = newPipeline("/Other/rack1");
    topology.remove(dc1Datanode);

    assertThat(dataCenterManager.reconcileAutoShadowPipelines()).isEqualTo(2);

    assertThat(pipelines).containsExactly(otherPipeline);
    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1", "dc2");
  }

  @Test
  void matchesDataCenterAtConfiguredTopologyLevel() throws Exception {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, REGION_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
    NetworkTopology regionalTopology = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    regionalTopology.add(MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/region/dc2/rack1"));
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(regionalTopology);
    newPipeline("/region/dc1/rack1");
    Pipeline otherDataCenter = newPipeline("/dc1/dc2/rack1");

    assertThat(dataCenterManager.reconcileAutoShadowPipelines()).isEqualTo(1);

    assertThat(pipelines).containsExactly(otherDataCenter);
  }

  @Test
  void rejectsUnknownDataCentersWhenAddingShadowOwnership() {
    assertThatThrownBy(() -> dataCenterManager.setShadow(Collections.singletonList("Unknown")))
        .isInstanceOf(SCMException.class).hasMessage("Unknown data center Unknown");
    assertThatThrownBy(() -> dataCenterManager.addAutoShadow(Collections.singletonList("Unknown")))
        .isInstanceOf(SCMException.class).hasMessage("Unknown data center Unknown");
  }

  @Test
  void updatesManualShadowWhileAutomaticShadowDataCenterIsAbsent() throws Exception {
    topology.remove(dc1Datanode);
    newPipeline("/dc1/rack1");
    newPipeline("/dc2/rack1");

    assertThat(dataCenterManager.setShadow(Collections.singletonList("dc2"))).isEqualTo(2);

    assertThat(pipelines).isEmpty();
    assertThat(dataCenterManager.getManualShadow()).containsExactly("dc2");
    assertThat(dataCenterManager.getAutoShadow()).containsExactly("dc1");
  }

  @Test
  void waitsBeforeRetryingFailedReconciliation() throws Exception {
    CountDownLatch firstAttempt = new CountDownLatch(1);
    CountDownLatch secondAttempt = new CountDownLatch(1);
    AtomicInteger attempts = new AtomicInteger();
    doAnswer(ignored -> {
      if (attempts.incrementAndGet() == 1) {
        firstAttempt.countDown();
      } else {
        // Bound the failure loop so the reproduction cannot flood test logs.
        config.setEnabled(false);
        secondAttempt.countDown();
      }
      throw new IOException("Pipeline closure failed");
    }).when(pipelineManager).closePipelines(any());

    monitor.start();

    assertThat(firstAttempt.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(secondAttempt.await(200, TimeUnit.MILLISECONDS))
        .as("Without a datanode event, failed reconciliation must wait for the configured interval")
        .isFalse();
  }

  @Test
  void retriesFailedReconciliationAfterConfiguredInterval() throws Exception {
    Duration interval = Duration.ofMillis(200);
    config.setReconciliationInterval(interval);
    CountDownLatch retried = new CountDownLatch(1);
    AtomicLong failedAt = new AtomicLong();
    AtomicLong retryDelay = new AtomicLong();
    doAnswer(ignored -> {
      if (failedAt.compareAndSet(0, System.nanoTime())) {
        throw new IOException("Pipeline closure failed");
      }
      retryDelay.set(System.nanoTime() - failedAt.get());
      config.setEnabled(false);
      retried.countDown();
      return 0;
    }).when(pipelineManager).closePipelines(any());

    monitor.start();

    assertThat(retried.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(retryDelay.get()).isGreaterThanOrEqualTo(interval.toNanos());
  }

  @Test
  void shutdownInterruptsWaitAfterFailedEvaluation() throws Exception {
    CountDownLatch failed = new CountDownLatch(1);
    AtomicReference<Thread> monitorThread = new AtomicReference<>();
    doAnswer(ignored -> {
      // Disable further evaluations if the unfixed monitor retries immediately.
      config.setEnabled(false);
      monitorThread.set(Thread.currentThread());
      failed.countDown();
      throw new IOException("Pipeline closure failed");
    }).when(pipelineManager).closePipelines(any());
    ExecutorService shutdownCaller = Executors.newSingleThreadExecutor();
    try {
      monitor.start();
      assertThat(failed.await(5, TimeUnit.SECONDS)).isTrue();
      GenericTestUtils.waitFor(() -> monitorThread.get().getState() == Thread.State.TIMED_WAITING, 10, 5000);

      shutdownCaller.submit(monitor::shutdown).get(1, TimeUnit.SECONDS);
    } finally {
      shutdownCaller.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void datanodeEventWakesMonitorAfterReconciliation(boolean evaluationFails) throws Exception {
    CountDownLatch firstAttempt = new CountDownLatch(1);
    CountDownLatch secondAttempt = new CountDownLatch(1);
    AtomicInteger attempts = new AtomicInteger();
    AtomicReference<Thread> monitorThread = new AtomicReference<>();
    doAnswer(ignored -> {
      if (attempts.incrementAndGet() == 1) {
        monitorThread.set(Thread.currentThread());
        firstAttempt.countDown();
        if (evaluationFails) {
          throw new IOException("Pipeline closure failed");
        }
      } else {
        config.setEnabled(false);
        secondAttempt.countDown();
      }
      return 0;
    }).when(pipelineManager).closePipelines(any());
    monitor.start();
    assertThat(firstAttempt.await(5, TimeUnit.SECONDS)).isTrue();
    GenericTestUtils.waitFor(() -> monitorThread.get().getState() == Thread.State.TIMED_WAITING, 10, 5000);

    monitor.onMessage(dc1Datanode, null);

    assertThat(secondAttempt.await(1, TimeUnit.SECONDS))
        .as("Datanode events must wake the monitor after either success or failure")
        .isTrue();
  }

  @Test
  void pendingDatanodeEventTriggersEvaluationAfterFailure() throws Exception {
    CountDownLatch retried = new CountDownLatch(1);
    AtomicInteger attempts = new AtomicInteger();
    doAnswer(ignored -> {
      if (attempts.incrementAndGet() == 1) {
        monitor.onMessage(dc1Datanode, null);
        throw new IOException("Pipeline closure failed");
      }
      config.setEnabled(false);
      retried.countDown();
      return 0;
    }).when(pipelineManager).closePipelines(any());

    monitor.start();

    assertThat(retried.await(1, TimeUnit.SECONDS))
        .as("An event received during a failed evaluation must not wait for the periodic retry")
        .isTrue();
  }

  private Pipeline newPipeline(String networkLocation) {
    Pipeline pipeline = mock(Pipeline.class);
    when(pipeline.getNodes()).thenReturn(Collections.singletonList(
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), networkLocation)));
    pipelines.add(pipeline);
    return pipeline;
  }
}
