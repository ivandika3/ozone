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
import static org.apache.ozone.test.MetricsAsserts.assertGauge;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterManagerConfigurationProto;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMServiceManager;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManager;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.pipeline.PipelineManager;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class TestDataCenterManager {
  private DataCenterManager manager;

  @BeforeAll
  static void setupTopologySchema() {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, true);
  }

  @AfterEach
  void cleanup() {
    if (manager != null) {
      manager.stop();
    }
  }

  @Test
  void tracksConfigurationInitialization() throws Exception {
    manager = newManager(mock(StatefulServiceStateManager.class),
        mock(PipelineManager.class));

    assertThat(manager.isInitialized()).isFalse();
    assertThatThrownBy(manager::getShadow)
        .isInstanceOf(SCMException.class)
        .extracting("result")
        .isEqualTo(SCMException.ResultCodes.DATA_CENTER_MANAGER_NOT_READY);

    manager.start();
    assertThat(manager.isInitialized()).isTrue();

    manager.stop();
    assertThat(manager.isInitialized()).isFalse();
  }

  @Test
  void persistsAndClearsAutomaticShadowOwnership() throws Exception {
    StatefulServiceStateManager stateManager =
        mock(StatefulServiceStateManager.class);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    when(pipelineManager.closePipelines(any())).thenReturn(1);
    manager = newManager(stateManager, pipelineManager);
    manager.start();
    manager.setShadow(Collections.singletonList("dc2"));

    assertThat(manager.addAutoShadow(Collections.singletonList("dc1")))
        .isEqualTo(1);
    assertThat(manager.getManualShadow()).containsExactly("dc2");
    assertThat(manager.getAutoShadow()).containsExactly("dc1");
    assertThat(manager.getShadow()).containsExactly("dc2", "dc1");
    DataCenterManager.ShadowState shadowState = manager.getShadowState();
    assertThat(shadowState.getManualShadow()).containsExactly("dc2");
    assertThat(shadowState.getAutoShadow()).containsExactly("dc1");
    assertThat(shadowState.getEffectiveShadow())
        .containsExactly("dc2", "dc1");

    MetricsRecordBuilder metrics = getMetrics(
        manager.getAutoShadowMetrics());
    assertGauge("AutoShadowDataCenters", 1L, metrics);
    assertGauge("AutoShadow", 1L, metrics);
    assertCounter("PipelineClosureAttempts", 1L, metrics);
    assertCounter("PipelineClosureSuccesses", 1L, metrics);

    assertThat(manager.clearAutoShadow("dc1")).isTrue();
    assertThat(manager.clearAutoShadow("dc1")).isFalse();
    assertThat(manager.getAutoShadow()).isEmpty();
    assertThat(manager.getShadow()).containsExactly("dc2");

    MetricsRecordBuilder clearedMetrics = getMetrics(
        manager.getAutoShadowMetrics());
    assertGauge("AutoShadowDataCenters", 0L, clearedMetrics);
    assertGauge("AutoShadow", 0L, clearedMetrics);

    ArgumentCaptor<ByteString> persisted = ArgumentCaptor.forClass(
        ByteString.class);
    verify(stateManager, times(3)).saveConfiguration(
        eq(manager.getServiceName()), persisted.capture());
    DataCenterManagerConfigurationProto lastPersisted =
        DataCenterManagerConfigurationProto.parseFrom(
            persisted.getValue());
    assertThat(lastPersisted.getShadowDcList()).containsExactly("dc2");
    assertThat(lastPersisted.getAutoShadowDcList()).isEmpty();
    verify(pipelineManager, times(2)).closePipelines(any());
  }

  @Test
  void doesNotPublishAutomaticShadowWhenPersistenceFails() throws Exception {
    StatefulServiceStateManager stateManager =
        mock(StatefulServiceStateManager.class);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    manager = newManager(stateManager, pipelineManager);
    manager.start();
    doThrow(new IOException("save failed")).when(stateManager)
        .saveConfiguration(eq(manager.getServiceName()), any());

    assertThatThrownBy(() -> manager.addAutoShadow(
        Collections.singletonList("dc1"),
        new LinkedHashSet<>(Arrays.asList("dc1", "dc2"))))
        .isInstanceOf(IOException.class)
        .hasMessage("save failed");

    assertThat(manager.getAutoShadow()).isEmpty();
    assertThat(manager.getShadow()).isEmpty();
    assertGauge("AutoShadowDataCenters", 0L,
        getMetrics(manager.getAutoShadowMetrics()));
    verify(pipelineManager, times(0)).closePipelines(any());
  }

  @Test
  void doesNotClearAutomaticShadowWhenPersistenceFails() throws Exception {
    StatefulServiceStateManager stateManager =
        mock(StatefulServiceStateManager.class);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    manager = newManager(stateManager, pipelineManager);
    manager.start();
    manager.addAutoShadow(Collections.singletonList("dc1"),
        new LinkedHashSet<>(Arrays.asList("dc1", "dc2")));
    doThrow(new IOException("save failed")).when(stateManager)
        .saveConfiguration(eq(manager.getServiceName()), any());

    assertThatThrownBy(() -> manager.clearAutoShadow("dc1"))
        .isInstanceOf(IOException.class)
        .hasMessage("save failed");

    assertThat(manager.getAutoShadow()).containsExactly("dc1");
    assertThat(manager.getShadow()).containsExactly("dc1");
    assertGauge("AutoShadowDataCenters", 1L,
        getMetrics(manager.getAutoShadowMetrics()));
  }

  @Test
  void revalidatesLastDataCenterSafetyWhenAddingAutomaticShadow()
      throws Exception {
    StatefulServiceStateManager stateManager =
        mock(StatefulServiceStateManager.class);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    manager = newManager(stateManager, pipelineManager);
    manager.start();

    manager.setShadow(Collections.singletonList("dc1"));
    DataCenterManager.AutoShadowResult result = manager.addAutoShadow(
        Collections.singletonList("dc2"),
        new LinkedHashSet<>(Arrays.asList("dc1", "dc2")));

    assertThat(result.getAddedDataCenters()).isEmpty();
    assertThat(result.getSuppressedDataCenters()).containsExactly("dc2");
    assertThat(manager.getManualShadow()).containsExactly("dc1");
    assertThat(manager.getAutoShadow()).isEmpty();
    assertThat(manager.getShadow()).containsExactly("dc1");
    verify(pipelineManager, times(1)).closePipelines(any());
  }

  @Test
  void serializesReconciliationWithClearingAutomaticShadow()
      throws Exception {
    StatefulServiceStateManager stateManager =
        mock(StatefulServiceStateManager.class);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    manager = newManager(stateManager, pipelineManager);
    manager.start();
    manager.addAutoShadow(Collections.singletonList("dc1"),
        new LinkedHashSet<>(Arrays.asList("dc1", "dc2")));
    reset(pipelineManager);

    CountDownLatch reconciliationStarted = new CountDownLatch(1);
    CountDownLatch releaseReconciliation = new CountDownLatch(1);
    CountDownLatch clearCompleted = new CountDownLatch(1);
    when(pipelineManager.closePipelines(any())).thenAnswer(ignored -> {
      reconciliationStarted.countDown();
      assertThat(releaseReconciliation.await(5, TimeUnit.SECONDS)).isTrue();
      return 0;
    });
    ExecutorService callers = Executors.newFixedThreadPool(2);
    try {
      Future<Integer> reconciliation =
          callers.submit(manager::reconcileAutoShadowPipelines);
      assertThat(reconciliationStarted.await(5, TimeUnit.SECONDS)).isTrue();

      Future<Boolean> clear = callers.submit(() -> {
        try {
          return manager.clearAutoShadow("dc1");
        } finally {
          clearCompleted.countDown();
        }
      });

      assertThat(clearCompleted.await(200, TimeUnit.MILLISECONDS)).isFalse();
      releaseReconciliation.countDown();
      assertThat(reconciliation.get(5, TimeUnit.SECONDS)).isZero();
      assertThat(clear.get(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      releaseReconciliation.countDown();
      callers.shutdownNow();
    }
  }

  private static DataCenterManager newManager(
      StatefulServiceStateManager stateManager,
      PipelineManager pipelineManager) {
    NetworkTopology topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    DatanodeDetails dc1 =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack1");
    DatanodeDetails dc2 =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    Arrays.asList(dc1, dc2).forEach(topology::add);

    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMServiceManager serviceManager = mock(SCMServiceManager.class);
    NodeManager nodeManager = mock(NodeManager.class);
    when(scm.getStatefulServiceStateManager()).thenReturn(stateManager);
    when(scm.getScmContext()).thenReturn(mock(SCMContext.class));
    when(scm.getSCMServiceManager()).thenReturn(serviceManager);
    when(scm.getScmNodeManager()).thenReturn(nodeManager);
    when(scm.getPipelineManager()).thenReturn(pipelineManager);
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
    return new DataCenterManager(scm);
  }
}
