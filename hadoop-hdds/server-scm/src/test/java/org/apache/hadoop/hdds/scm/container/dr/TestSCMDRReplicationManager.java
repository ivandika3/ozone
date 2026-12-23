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

package org.apache.hadoop.hdds.scm.container.dr;

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.THREE;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getDrReplicaReport;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getDrReplicaReports;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getProgress;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getReport;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getRpoLagMillis;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getRpoState;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getStaleDrReplicaReports;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.recordAssignment;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.LifeCycleState;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.SCMDRReplicationConfigurationProto;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto.Status;
import org.apache.hadoop.hdds.scm.HddsTestUtils;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerNotFoundException;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRPlacementPolicy.DataRecoveryTargetChooser;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment.State;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaPendingOps;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMService;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManager;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.node.PendingContainerTracker;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.container.upgrade.UpgradeUtils;
import org.apache.hadoop.ozone.protocol.commands.CloseContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupSourceDeltasCommand;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRPromoteTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.ozone.protocol.commands.DRValidateTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DeleteContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.ReplicateContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.event.Level;

/**
 * Tests SCM DR progress and assignment state.
 */
class TestSCMDRReplicationManager {

  private static final long SCM_CONTAINER_SIZE = 1024L;

  @BeforeAll
  static void setup() {
    GenericTestUtils.setLogLevel(SCMDRReplicationManager.LOG, Level.DEBUG);
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
  }

  @Test
  void enablesDrServiceWhenScmIsReady() throws Exception {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(true);
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(true);
    when(context.isInSafeMode()).thenReturn(false);
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, (target, command) -> { },
            null, null, null, context);

    try {
      assertThat(subject.isEnabled()).isFalse();

      subject.setDrEnabled(true);

      assertThat(subject.isEnabled()).isTrue();
      assertThat(subject.isRunning()).isTrue();
    } finally {
      subject.stop();
    }
  }

  @Test
  void disablingDrServiceStopsOnce() throws IOException {
    SCMDRReplicationManager subject = spy(newManager(config()));

    subject.setDrEnabled(false);

    verify(subject, times(1)).stop();
  }

  @Test
  void disablingDrMarksReconciliationUnavailableInMetrics() throws IOException {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRMetrics metrics = SCMDRMetrics.create();
    try {
      SCMDRReplicationManager subject =
          newManager(config, null, (target, command) -> { }, metrics);
      metrics.setServiceStatus(true, true);
      setNonZeroDrWorkloadMetrics(metrics);

      subject.setDrEnabled(false);

      assertThat(metrics.getDrEnabled()).isZero();
      assertThat(metrics.getDrReconciliationRunnable()).isZero();
      assertDrWorkloadMetricsCleared(metrics);
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void pausedDrMarksReconciliationNotRunnableInMetrics() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRMetrics metrics = SCMDRMetrics.create();
    try {
      SCMDRReplicationManager subject = newManager(config, null,
          (target, command) -> { }, metrics, null, null, safeModeContext());

      subject.notifyStatusChanged();

      assertThat(metrics.getDrEnabled()).isEqualTo(1L);
      assertThat(metrics.getDrReconciliationRunnable()).isZero();
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void followerClearsDrWorkloadMetrics() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRMetrics metrics = SCMDRMetrics.create();
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(true, false);
    when(context.isInSafeMode()).thenReturn(false);
    try {
      SCMDRReplicationManager subject = newManager(config, null,
          (target, command) -> { }, metrics, null, null, context);
      subject.notifyStatusChanged();
      setNonZeroDrWorkloadMetrics(metrics);

      subject.notifyStatusChanged();

      assertThat(metrics.getDrEnabled()).isEqualTo(1L);
      assertThat(metrics.getDrReconciliationRunnable()).isZero();
      assertDrWorkloadMetricsCleared(metrics);
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void losingLeadershipReleasesTargetAllocation() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMContext context = mock(SCMContext.class);
    when(context.isInSafeMode()).thenReturn(false);
    when(context.isLeaderReady()).thenReturn(false);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(target), new RecordingCommandSink(), null,
        stateManager, null, context, Clock.systemUTC(), false, nodeManager,
        null);

    SCMDRReplicationAssignment assignment =
        subject.allocateOpenContainerAssignment(1L,
            Collections.singletonList(source), Collections.singletonList(target),
            20L, SCM_CONTAINER_SIZE);
    assertThat(assignment).isNotNull();
    assertThat(stateManager.deleteState(
        HddsProtos.ContainerID.newBuilder().setId(1L).build(),
        assignment.getAssignmentEpoch())).isTrue();

    subject.notifyStatusChanged();

    verify(nodeManager).removePendingAllocationForDatanode(targetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void missingPersistedStateDefaultsToDisabledWithoutPersisting()
      throws IOException {
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    SCMDRReplicationManager subject = new SCMDRReplicationManager(config(),
        placementSuccess(targetDn("dc2")), (target, command) -> { },
        mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerWithSpace(),
        testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), SCM_CONTAINER_SIZE,
        statefulServiceStateManager);

    assertThat(subject.isEnabled()).isFalse();
    verify(statefulServiceStateManager, never())
        .saveConfiguration(eq("SCMDRReplicationManager"), any(ByteString.class));
  }

  @Test
  void unsupportedPlacementDoesNotPersistEnableTransition()
      throws IOException {
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(false);
    SCMDRReplicationManager subject = new SCMDRReplicationManager(config(),
        placementPolicy, (target, command) -> { }, mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerWithSpace(),
        testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), SCM_CONTAINER_SIZE,
        statefulServiceStateManager);

    assertThatThrownBy(() -> subject.setDrEnabled(true))
        .isInstanceOf(SCMException.class);
    verify(statefulServiceStateManager, never())
        .saveConfiguration(eq("SCMDRReplicationManager"), any(ByteString.class));
  }

  @Test
  void setDrEnabledDoesNotChangeLocalStateWhenPersistenceFails()
      throws IOException {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    when(placementPolicy.supportDR()).thenReturn(true);
    doThrow(new IOException("save failed")).when(statefulServiceStateManager)
        .saveConfiguration(eq("SCMDRReplicationManager"), any(ByteString.class));
    SCMDRReplicationManager subject = new SCMDRReplicationManager(config,
        placementPolicy, (target, command) -> { }, mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerWithSpace(),
        testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null),
        SCM_CONTAINER_SIZE, statefulServiceStateManager);

    assertThatThrownBy(() -> subject.setDrEnabled(true))
        .isInstanceOf(IOException.class);

    assertThat(subject.isEnabled()).isFalse();
  }

  @Test
  void failsInitializationWhenPersistedStateCannotBeRead() throws IOException {
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    when(statefulServiceStateManager.readConfiguration(
        "SCMDRReplicationManager"))
        .thenThrow(new IOException("read failed"));

    assertThatThrownBy(() -> new SCMDRReplicationManager(config(),
        placementSuccess(targetDn("dc2")), (target, command) -> { },
        mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerWithSpace(),
        testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), SCM_CONTAINER_SIZE,
        statefulServiceStateManager))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("read failed");
  }

  @Test
  void failsInitializationWhenPersistedEnabledStateHasUnsupportedPlacement()
      throws IOException {
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    when(statefulServiceStateManager.readConfiguration(
        "SCMDRReplicationManager"))
        .thenReturn(SCMDRReplicationConfigurationProto.newBuilder()
            .setEnabled(true)
            .build()
            .toByteString());
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(false);

    assertThatThrownBy(() -> new SCMDRReplicationManager(config(),
        placementPolicy, (target, command) -> { }, mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerWithSpace(),
        testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), SCM_CONTAINER_SIZE,
        statefulServiceStateManager))
        .isInstanceOf(SCMException.class)
        .hasMessageContaining("DR replication requires a container placement policy");
  }

  @Test
  void pausesAfterRuntimePersistedStateReloadFailure() throws IOException {
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    when(statefulServiceStateManager.readConfiguration(
        "SCMDRReplicationManager"))
        .thenReturn(SCMDRReplicationConfigurationProto.newBuilder()
            .setEnabled(true)
            .build()
            .toByteString())
        .thenThrow(new IOException("reload failed"));
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(true);
    when(context.isInSafeMode()).thenReturn(false);

    SCMDRReplicationManager subject = new SCMDRReplicationManager(config(),
        placementSuccess(targetDn("dc2")), (target, command) -> { },
        mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L, context,
        Clock.systemUTC(), nodeManagerWithSpace(), testContainerManager(),
        new ContainerReplicaPendingOps(Clock.systemUTC(), null),
        SCM_CONTAINER_SIZE, statefulServiceStateManager);

    subject.notifyStatusChanged();

    assertThat(subject.isEnabled()).isTrue();
    assertThat(subject.shouldRun()).isFalse();
    assertThat(subject.isRunning()).isFalse();
  }

  @Test
  void resumesAfterRuntimePersistedStateReloadRecovers() throws Exception {
    StatefulServiceStateManager statefulServiceStateManager =
        mock(StatefulServiceStateManager.class);
    ByteString enabledConfiguration =
        SCMDRReplicationConfigurationProto.newBuilder()
            .setEnabled(true)
            .build()
            .toByteString();
    when(statefulServiceStateManager.readConfiguration(
        "SCMDRReplicationManager"))
        .thenReturn(enabledConfiguration)
        .thenReturn(enabledConfiguration)
        .thenThrow(new IOException("reload failed"))
        .thenReturn(enabledConfiguration);
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(true);
    when(context.isInSafeMode()).thenReturn(false);
    SCMDRReplicationManager subject = new SCMDRReplicationManager(config(),
        placementSuccess(targetDn("dc2")), (target, command) -> { },
        mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L, context,
        Clock.systemUTC(), nodeManagerWithSpace(), testContainerManager(),
        new ContainerReplicaPendingOps(Clock.systemUTC(), null),
        SCM_CONTAINER_SIZE, statefulServiceStateManager);

    try {
      subject.notifyStatusChanged();
      assertThat(subject.isRunning()).isTrue();

      subject.notifyStatusChanged();
      assertThat(subject.isEnabled()).isTrue();
      GenericTestUtils.waitFor(() -> !subject.isRunning(), 10, 5_000);

      subject.notifyStatusChanged();
      assertThat(subject.shouldRun()).isTrue();
      assertThat(subject.isRunning()).isTrue();
    } finally {
      subject.stop();
    }
  }

  @Test
  void adminSourceDatanodeCanProceedWhenAlternateSourceCanServeDR()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    DatanodeDetails sourceRemaining = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink());
    recordAssignment(subject, assignment(1L, 1L,
        Arrays.asList(sourceLeaving, sourceRemaining), target, "dc1", "dc2",
        7L, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminSourceDatanodeCanProceedForQuasiClosedContainerWhenAlternateSourceCanServeDR()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    DatanodeDetails sourceRemaining = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink());
    recordAssignment(subject, assignment(1L, 1L,
        Arrays.asList(sourceLeaving, sourceRemaining), target, "dc1", "dc2",
        7L, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminSourceDatanodeBlocksWhenItIsOnlyAssignmentSource()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForSourceContainer(sourceLeaving,
        ContainerID.valueOf(1L), target);
    SCMDRReplicationManager subject =
        newManagerWithNodeManager(config, placementSuccess(target),
            new RecordingCommandSink(), nodeManager);
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(sourceLeaving), target, "dc1", "dc2",
        7L, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isFalse();
    assertThat(status.getWaitingCount()).isEqualTo(1);
    assertThat(status.getReasonCounts())
        .containsEntry(SCMDRReplicationManager.DatanodeAdminDRReason
            .NO_ALTERNATE_SOURCE, 1);
  }

  @Test
  void adminSourceDatanodeBlocksForQuasiClosedContainerWhenItIsOnlyAssignmentSource()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForSourceContainer(sourceLeaving,
        ContainerID.valueOf(1L), target);
    SCMDRReplicationManager subject =
        newManagerWithNodeManager(config, placementSuccess(target),
            new RecordingCommandSink(), nodeManager);
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(sourceLeaving), target, "dc1", "dc2",
        7L, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isFalse();
    assertThat(status.getWaitingCount()).isEqualTo(1);
    assertThat(status.getReasonCounts())
        .containsEntry(SCMDRReplicationManager.DatanodeAdminDRReason
            .NO_ALTERNATE_SOURCE, 1);
  }

  @Test
  void adminSourceDatanodeBlocksWhenAlternateSourceIsDecommissioning()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    DatanodeDetails sourceDecommissioning = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForSourceContainer(sourceLeaving,
        ContainerID.valueOf(1L), sourceDecommissioning, target);
    when(nodeManager.getNodeStatus(sourceDecommissioning))
        .thenReturn(NodeStatus.valueOf(
            HddsProtos.NodeOperationalState.DECOMMISSIONING,
            HddsProtos.NodeState.HEALTHY));
    SCMDRReplicationManager subject =
        newManagerWithNodeManager(config, placementSuccess(target),
            new RecordingCommandSink(), nodeManager);
    recordAssignment(subject, assignment(1L, 1L,
        Arrays.asList(sourceLeaving, sourceDecommissioning), target, "dc1",
        "dc2", 7L, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isFalse();
    assertThat(status.getWaitingCount()).isEqualTo(1);
    assertThat(status.getReasonCounts())
        .containsEntry(SCMDRReplicationManager.DatanodeAdminDRReason
            .NO_ALTERNATE_SOURCE, 1);
  }

  @Test
  void adminSourceDatanodeCanProceedForQuasiClosedContainerWithCaughtUpHostReplica()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink());
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(sourceLeaving), target, "dc1", "dc2",
        7L, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminSourceDatanodeCanProceedWhenNoAssignmentExists()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    CapturingPlacementPolicy placementPolicy =
        new CapturingPlacementPolicy(targetDn("dc2"));
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink);

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
    assertThat(placementPolicy.invocations).isZero();
    assertThat(subject.getAssignment(1L)).isNull();
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void adminSourceDatanodeCanProceedForQuasiClosedContainerWhenNoAssignmentExists()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    CapturingPlacementPolicy placementPolicy =
        new CapturingPlacementPolicy(targetDn("dc2"));
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink);

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
    assertThat(placementPolicy.invocations).isZero();
    assertThat(subject.getAssignment(1L)).isNull();
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void adminHostDatanodeBlocksWhileItIsActiveDRHost() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink());
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        SCMDRReplicationAssignment.State.PROMOTING));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(target);

    assertThat(status.isAllowed()).isFalse();
    assertThat(status.getWaitingCount()).isEqualTo(1);
    assertThat(status.getReasonCounts())
        .containsEntry(SCMDRReplicationManager.DatanodeAdminDRReason
            .ACTIVE_DR_REPLICATION, 1);
  }

  @Test
  void adminSourceDatanodeCanProceedForEmptyClosedContainer()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails sourceLeaving = sourceDn("dc1");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(targetDn("dc2")),
            new RecordingCommandSink());

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(sourceLeaving);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminHostDatanodeCanProceedForEmptyClosedContainerAssignment()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(
        emptyClosedContainer(1L), emptyReplica(target));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink(), nodeManagerWithSpace(),
            containerManager);
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 0L,
        SCMDRReplicationAssignment.State.PROMOTING));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(target);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminHostDatanodeCanProceedForMissingAssignmentContainer()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager =
        missingContainerManagerFor(ContainerID.valueOf(1L));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink(), nodeManagerWithSpace(),
            containerManager);
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        SCMDRReplicationAssignment.State.PROMOTING));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(target);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminHostDatanodeCanProceedForCaughtUpHostReplica()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        replica(target));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink(), nodeManagerWithSpace(),
            containerManager);
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        SCMDRReplicationAssignment.State.PROMOTING));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(target);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void adminHostDatanodeCanProceedForCaughtUpHiddenDRReplica()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target),
            new RecordingCommandSink());
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        SCMDRReplicationAssignment.State.PROMOTING));
    subject.recordDrReplicaReport(target,
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED));

    SCMDRReplicationManager.DatanodeAdminDRStatus status =
        subject.checkAdminTransitionAllowed(target);

    assertThat(status.isAllowed()).isTrue();
    assertThat(status.getWaitingCount()).isZero();
  }

  @Test
  void excludesHostDcNodesFromNormalReplicationTargets() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source1 = targetDn("dc0");
    DatanodeDetails source2 = targetDn("dc0");
    DatanodeDetails source3 = targetDn("dc0");
    DatanodeDetails target = targetDn("dc1");
    DatanodeDetails otherHost = targetDn("dc1");
    DatanodeDetails sourceCandidate = targetDn("dc0");
    DatanodeDetails similarlyNamedDc = targetDn("dc10");
    NodeManager nodeManager = nodeManagerWithTopology(sourceCandidate, target,
        otherHost, similarlyNamedDc);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(sourceCandidate, target, otherHost,
            similarlyNamedDc));
    SCMDRReplicationManager subject = newManager(config, null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment =
        new SCMDRReplicationAssignment.Builder()
            .setContainerID(1L)
            .setAssignmentEpoch(1L)
            .setSourceDns(Arrays.asList(source1, source2, source3))
            .setTargetDn(target)
            .setSourceDataCenter("dc0")
            .setTargetDataCenter("dc1")
            .setSourceBlockCommitSequenceId(0L)
            .setState(State.OPEN)
            .setPreviousState(State.OPEN)
            .build();
    recordAssignment(subject, assignment);
    List<DatanodeDetails> excluded = new ArrayList<>();

    subject.addNormalReplicationTargetExclusions(
        container(1L, LifeCycleState.CLOSED), excluded);

    assertThat(excluded).containsExactlyInAnyOrder(target, otherHost);
  }

  @Test
  void doesNotExcludeHostDcAfterPromotion() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source1 = targetDn("dc0");
    DatanodeDetails source2 = targetDn("dc0");
    DatanodeDetails source3 = targetDn("dc0");
    DatanodeDetails target = targetDn("dc1");
    SCMDRReplicationAssignment assignment =
        new SCMDRReplicationAssignment.Builder()
            .setContainerID(1L)
            .setAssignmentEpoch(1L)
            .setSourceDns(Arrays.asList(source1, source2, source3))
            .setTargetDn(target)
            .setSourceDataCenter("dc0")
            .setTargetDataCenter("dc1")
            .setSourceBlockCommitSequenceId(0L)
            .setState(State.PROMOTED)
            .setPreviousState(State.PROMOTING)
            .build();
    recordAssignment(subject, assignment);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Collections.singletonList(target));
    List<DatanodeDetails> excluded = new ArrayList<>();

    subject.addNormalReplicationTargetExclusions(
        container(1L, LifeCycleState.CLOSED), excluded);

    assertThat(excluded).isEmpty();
  }

  @Test
  void disabledDrExcludesNonPromotedAssignmentTargetsWithoutReports() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject = newManager(config());
    for (State state : EnumSet.complementOf(EnumSet.of(State.PROMOTED))) {
      long containerID = state.ordinal() + 1L;
      recordAssignment(subject, assignment(containerID, 7L,
          Collections.singletonList(source), target, "dc1", "", 100L, state));
      List<DatanodeDetails> excluded = new ArrayList<>();

      subject.addNormalReplicationTargetExclusions(container(containerID, LifeCycleState.CLOSED), excluded);
      subject.addNormalReplicationTargetExclusions(container(containerID, LifeCycleState.CLOSED), excluded);

      assertThat(excluded).containsExactly(target);
    }
  }

  @Test
  void excludesReportedHiddenDrReplicasWithoutAssignmentsRegardlessOfEnabledState() {
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails unrelatedTarget = targetDn("dc2");
    for (boolean enabled : new boolean[] {false, true}) {
      TestSCMDRReplicationConfig config = config();
      config.setEnabled(enabled);
      SCMDRReplicationManager subject = newManager(config);
      subject.recordDrReplicaReport(target, drReplica(1L, 100L, ContainerReplicaProto.State.OPEN, 7L));
      subject.recordDrReplicaReport(unrelatedTarget, drReplica(2L, 100L, ContainerReplicaProto.State.OPEN, 8L));
      List<DatanodeDetails> excluded = new ArrayList<>(Collections.singletonList(target));

      subject.addNormalReplicationTargetExclusions(container(1L, LifeCycleState.CLOSED), excluded);
      subject.addNormalReplicationTargetExclusions(container(1L, LifeCycleState.CLOSED), excluded);

      assertThat(excluded).containsExactly(target);
      excluded.clear();
      subject.addNormalReplicationTargetExclusions(container(1L, LifeCycleState.CLOSED), excluded);
      assertThat(excluded).containsExactly(target);
    }
  }

  @Test
  void disablingDrExcludesKnownTargetsWithoutChangingDurableState() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null, stateManager, null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails cleanupTarget = targetDn("dc2");
    DatanodeDetails unrelatedTarget = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L,
        Collections.singletonList(source), target, "dc1", "dc2", 100L, State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target, drReplica(1L, 90L, ContainerReplicaProto.State.OPEN, 8L));
    subject.recordDrReplicaReport(oldTarget, drReplica(1L, 80L, ContainerReplicaProto.State.OPEN, 7L));
    subject.recordDrReplicaReport(unrelatedTarget, drReplica(2L, 80L, ContainerReplicaProto.State.OPEN, 7L));
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(1L, cleanupTarget, 6L, 8L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, 1_000L, 1_000L, 0L);
    stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(2L, unrelatedTarget, 6L, 8L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, 1_000L, 1_000L, 0L).toProtobuf());
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress(1L, 8L, 90L, 100L, target), 1_000L, 1_000L);
    stateManager.putProgressCheckpoint(checkpoint.toProtobuf());
    subject.setDrEnabled(false);
    List<DatanodeDetails> excluded = new ArrayList<>();

    subject.addNormalReplicationTargetExclusions(container(1L, LifeCycleState.CLOSED), excluded);
    subject.reconcileAssignments(2_000L);

    assertThat(excluded).containsExactlyInAnyOrder(target, oldTarget, cleanupTarget);
    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L)).toProtobuf())
        .isEqualTo(assignment.toProtobuf());
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)).toProtobuf())
        .isEqualTo(checkpoint.toProtobuf());
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey()).toProtobuf())
        .isEqualTo(cleanup.toProtobuf());
    assertThat(stateManager.getStaleReplicaCleanups()).hasSize(2);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void disabledDrRetainsCleanupTargetExclusionAfterDeletionReport() throws Exception {
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject =
        newManager(config(), null, new RecordingCommandSink(), null, stateManager, null);
    DatanodeDetails target = targetDn("dc2");
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(1L, target, 7L, 8L,
        SCMDRStaleReplicaCleanup.Reason.OLD_EPOCH_REPORT, 1_000L, 1_000L, 0L);
    stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
    subject.recordDrReplicaReport(target, drReplica(1L, 100L, ContainerReplicaProto.State.OPEN, 7L));

    subject.handleContainerReplicaReport(target, container(1L, LifeCycleState.CLOSED),
        drReplica(1L, 100L, ContainerReplicaProto.State.DELETED, 7L));
    List<DatanodeDetails> excluded = new ArrayList<>();
    subject.addNormalReplicationTargetExclusions(container(1L, LifeCycleState.CLOSED), excluded);

    assertThat(stateManager.getDrReplicaReport(ContainerID.valueOf(1L), target)).isNull();
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey()).toProtobuf())
        .isEqualTo(cleanup.toProtobuf());
    assertThat(excluded).containsExactly(target);
  }

  @Test
  void deletionReportReleasesReportOnlyTargetExclusionWhileDisabled() {
    SCMDRReplicationManager subject = newManager(config());
    DatanodeDetails target = targetDn("dc2");
    ContainerInfo container = container(1L, LifeCycleState.CLOSED);
    subject.recordDrReplicaReport(target, drReplica(1L, 100L, ContainerReplicaProto.State.OPEN, 7L));
    List<DatanodeDetails> excluded = new ArrayList<>();
    subject.addNormalReplicationTargetExclusions(container, excluded);
    assertThat(excluded).containsExactly(target);

    subject.handleContainerReplicaReport(target, container,
        drReplica(1L, 100L, ContainerReplicaProto.State.DELETED, 7L));
    excluded.clear();
    subject.addNormalReplicationTargetExclusions(container, excluded);

    assertThat(excluded).isEmpty();
  }

  @Test
  void promotedAssignmentStillExcludesReportedHiddenReplica() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, 8L, Collections.singletonList(source),
        target, "dc1", "dc2", 100L, State.PROMOTED));
    subject.recordDrReplicaReport(target, drReplica(1L, 100L, ContainerReplicaProto.State.CLOSED, 8L));
    List<DatanodeDetails> excluded = new ArrayList<>();

    subject.addNormalReplicationTargetExclusions(container(1L, LifeCycleState.CLOSED), excluded);

    assertThat(excluded).containsExactly(target);
  }

  @Test
  void issuesOneTargetPullAssignmentWhenEnabled() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source1 = sourceDn("dc1");
    DatanodeDetails source2 = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(target), sink);
    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(1L,
        Arrays.asList(source1, source2), Collections.singletonList(target),
        20L, 0L);

    assertThat(assignment).isNotNull();
    assertThat(assignment.getContainerID()).isEqualTo(1L);
    assertThat(assignment.getAssignmentEpoch()).isEqualTo(1L);
    assertThat(assignment.getSourceDns()).containsExactly(source1, source2);
    assertThat(assignment.getTargetDn()).isEqualTo(target);
    assertThat(sink.commands).hasSize(1);
    DRStartTargetContainerReplicationCommand targetCommand = sink.startTargetReplicationCommands().get(0);
    assertThat(targetCommand.getContainerID()).isEqualTo(1L);
    assertThat(targetCommand.getSources())
        .containsExactly(source1, source2);
    assertThat(targetCommand.getSource()).isEqualTo(source1);
    assertThat(targetCommand.getTarget()).isEqualTo(target);
    assertThat(targetCommand.getAssignmentEpoch()).isEqualTo(1L);
  }

  @Test
  void automaticShadowSuppressesCommandAfterStalePlacement() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(true);
    when(placementPolicy.chooseTarget(any(), any(), anyLong()))
        .thenReturn(SCMDRPlacementPolicy.Result.success(
            target, "dc1", "dc2"));
    when(placementPolicy.isAutoShadowedMapping("dc1")).thenReturn(true);
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink);

    SCMDRReplicationAssignment assignment =
        subject.allocateOpenContainerAssignment(1L,
            Collections.singletonList(source),
            Collections.singletonList(target), 20L, 0L);

    assertThat(assignment).isNotNull();
    assertThat(subject.getAssignment(1L)).isNotNull();
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void reservesTargetAllocationForNewAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    when(nodeManager.checkSpaceAndRecordAllocation(targetInfo,
        ContainerID.valueOf(1L))).thenReturn(true);
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(target), sink, null, null, null, null,
        Clock.systemUTC(), false, nodeManager, null);

    SCMDRReplicationAssignment assignment =
        subject.allocateOpenContainerAssignment(1L,
            Collections.singletonList(source), Collections.singletonList(target),
            20L, SCM_CONTAINER_SIZE);

    assertThat(assignment).isNotNull();
    verify(nodeManager).checkSpaceAndRecordAllocation(targetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void rejectsAssignmentWhenTargetSlotWasTakenAfterPlacement() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    when(nodeManager.checkSpaceAndRecordAllocation(targetInfo,
        ContainerID.valueOf(1L))).thenReturn(false);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(target), sink, null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, null);

    assertThat(subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(target),
        20L, SCM_CONTAINER_SIZE)).isNull();

    verify(nodeManager).checkSpaceAndRecordAllocation(targetInfo,
        ContainerID.valueOf(1L));
    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L))).isNull();
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @Test
  void releasesTargetSlotWhenAssignmentPersistenceFails() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.putAssignmentIfAbsent(any()))
        .thenThrow(new IOException("Failed to persist assignment"));
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(target), sink, null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, null);

    assertThat(subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(target),
        20L, SCM_CONTAINER_SIZE)).isNull();

    verify(nodeManager).checkSpaceAndRecordAllocation(targetInfo,
        ContainerID.valueOf(1L));
    verify(nodeManager).removePendingAllocationForDatanode(targetInfo,
        ContainerID.valueOf(1L));
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @Test
  void skipsOpenPipelineAssignmentWhenContainerIsNotDREnabled() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    CapturingPlacementPolicy placementPolicy =
        new CapturingPlacementPolicy(target);
    NodeManager nodeManager = nodeManagerWithSpace();
    SCMDRReplicationManager subject =
        newManagerWithNodeManager(config, placementPolicy,
            new RecordingCommandSink(),
            nodeManager);
    ContainerInfo container = container(1L, LifeCycleState.OPEN);

    SCMDRReplicationAssignment assignment =
        subject.allocateOpenContainerAssignment(
            container, pipeline(source));

    assertThat(assignment).isNull();
    assertThat(placementPolicy.invocations).isZero();
    verifyNoInteractions(nodeManager);
  }

  @Test
  void returnsExistingOpenAssignmentWithoutChoosingPlacement() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    CapturingPlacementPolicy placementPolicy = new CapturingPlacementPolicy(target);
    SCMDRReplicationManager subject = newManager(config, placementPolicy, new RecordingCommandSink());
    SCMDRReplicationAssignment existing = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(4L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(20L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, existing);

    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.emptyList(), 21L, 0L);

    assertThat(assignment.getContainerID()).isEqualTo(existing.getContainerID());
    assertThat(assignment.getAssignmentEpoch())
        .isEqualTo(existing.getAssignmentEpoch());
    assertThat(assignment.getSourceDns()).containsExactlyElementsOf(
        existing.getSourceDns());
    assertThat(assignment.getTargetDn()).isEqualTo(existing.getTargetDn());
    assertThat(assignment.getState()).isEqualTo(existing.getState());
    assertThat(placementPolicy.invocations).isZero();
  }

  @Test
  void returnsExistingNonOpenAssignmentWithoutChoosingPlacement() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    CapturingPlacementPolicy placementPolicy = new CapturingPlacementPolicy(target);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementPolicy, sink);
    SCMDRReplicationAssignment existing = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(4L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(20L)
        .setState(State.CLOSED_CATCHING_UP)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, existing);
    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.emptyList(), 21L, 0L);

    assertThat(assignment).isEqualTo(existing);
    assertThat(placementPolicy.invocations).isZero();
    assertThat(sink.commands).isEmpty();
  }

  @Test
  void returnsExistingOpenPipelineAssignmentWithoutScanningNodes() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    CapturingPlacementPolicy placementPolicy = new CapturingPlacementPolicy(target);
    SCMDRReplicationManager subject = newManager(config, placementPolicy, new RecordingCommandSink());
    SCMDRReplicationAssignment existing = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(4L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(20L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, existing);
    NodeManager nodeManager = nodeManagerWithSpace();

    ContainerInfo container = drEnabledContainer(1L, LifeCycleState.OPEN);
    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(container,
        pipeline(source));

    assertThat(assignment.getContainerID()).isEqualTo(existing.getContainerID());
    assertThat(assignment.getAssignmentEpoch())
        .isEqualTo(existing.getAssignmentEpoch());
    assertThat(assignment.getSourceDns()).containsExactlyElementsOf(
        existing.getSourceDns());
    assertThat(assignment.getTargetDn()).isEqualTo(existing.getTargetDn());
    assertThat(assignment.getState()).isEqualTo(existing.getState());
    assertThat(placementPolicy.invocations).isZero();
    verifyNoInteractions(nodeManager);
  }

  @Test
  void doesNotSendCommandWhenCreateLosesRaceToConcurrentReassignment()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails reassignedTarget = targetDn("dc2");
    SCMDRReplicationAssignment reassigned = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(reassignedTarget)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(20L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(null, reassigned);
    when(stateManager.putAssignmentIfAbsent(any()))
        .thenReturn(null);
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink,
            null, stateManager, null);

    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(target),
        21L, 0L);

    assertThat(assignment.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(assignment.getTargetDn()).isEqualTo(reassignedTarget);
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"false, true", "true, false", "false, false"})
  void disabledOpenContainerAllocationDoesNotWaitForServiceLock(boolean enabled, boolean containerDrEnabled)
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(enabled);
    SCMDRReplicationManager subject = newManager(config);
    ContainerInfo container = new ContainerInfo.Builder()
        .setContainerID(1L)
        .setReplicationConfig(RatisReplicationConfig.getInstance(THREE))
        .setState(LifeCycleState.OPEN)
        .setOwner("TEST")
        .setDrEnabled(containerDrEnabled)
        .build();
    Pipeline pipeline = pipeline(sourceDn("dc1"));
    Field field = SCMDRReplicationManager.class.getDeclaredField("serviceLock");
    field.setAccessible(true);
    Lock serviceLock = (Lock) field.get(subject);
    ExecutorService executor = Executors.newSingleThreadExecutor();

    serviceLock.lock();
    try {
      assertThat(executor.submit(() -> subject.allocateOpenContainerAssignment(container, pipeline))
          .get(5, TimeUnit.SECONDS)).isNull();
    } finally {
      serviceLock.unlock();
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void doesNotIssueAssignmentWhenDisabled() {
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config(), placementSuccess(targetDn("dc2")), sink);

    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(sourceDn("dc1")),
        Collections.singletonList(targetDn("dc2")), 20L, 0L);

    assertThat(assignment).isNull();
    assertThat(sink.commands).isEmpty();
  }

  @Test
  void ignoresStaleProgressEpoch() {
    SCMDRReplicationManager subject = newManager(config());
    long currentAssignmentEpoch = 3L;
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");

    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(currentAssignmentEpoch)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(12L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        report(1L, 3L, 10L, 12L, 1000L, source, target,
            DRContainerReplicationReportProto.Status.STREAMING), 2000L))
        .isTrue();
    assertThat(subject.handleProgressReport(target,
        report(1L, 2L, 99L, 99L, 1500L, source, target,
            DRContainerReplicationReportProto.Status.STREAMING), 2500L))
        .isFalse();

    SCMDRProgressState progress = getProgress(subject, 1L);
    assertThat(progress.getAssignmentEpoch()).isEqualTo(3L);
    assertThat(progress.getDurableBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(progress.getSourceBlockCommitSequenceId()).isEqualTo(12L);
  }

  @Test
  void ignoresProgressReportWithInvalidTimestamps() {
    SCMDRReplicationManager subject = newManager(config());
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 3L, source,
        target, 12L, SCMDRReplicationAssignment.State.OPEN, 0);
    recordAssignment(subject, assignment);
    DRContainerReplicationReportProto validReport =
        report(1L, 3L, 10L, 12L, 1000L, source, target,
            DRContainerReplicationReportProto.Status.STREAMING);

    assertThat(subject.handleProgressReport(target,
        validReport.toBuilder().clearReportTime().build(), 2000L)).isFalse();
    assertThat(subject.handleProgressReport(target,
        validReport.toBuilder().setReportTime(0L).build(), 2000L)).isFalse();
    assertThat(subject.handleProgressReport(target,
        validReport.toBuilder().setReportTime(-1L).build(), 2000L)).isFalse();
    assertThat(subject.handleProgressReport(target,
        validReport.toBuilder().setLastDurableUpdateTime(-1L).build(),
        2000L)).isFalse();

    assertThat(getProgress(subject, 1L)).isNull();
  }

  @Test
  void computesRpoLagFromOldestUnrecoveredPutBlockTime() {
    SCMDRReplicationManager subject = newManager(config());

    SCMDRReplicationAssignment assignment =
        recordOpenAssignment(subject, 1L, 3L, 12L);
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 119000L, 1000L), 120000L))
        .isTrue();

    assertThat(getRpoLagMillis(subject, 1L, 121000L)).isEqualTo(120000L);
    assertThat(getRpoState(subject, 1L, 121000L))
        .isEqualTo(SCMDRReplicationManager.RPOState.CRITICAL);
  }

  @Test
  void treatsCaughtUpProgressAsZeroRpoLag() {
    SCMDRReplicationManager subject = newManager(config());

    SCMDRReplicationAssignment assignment =
        recordOpenAssignment(subject, 1L, 3L, 12L);
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 12L, 12L, 119000L, 0L), 120000L)).isTrue();

    assertThat(getRpoLagMillis(subject, 1L, 121000L)).isEqualTo(0L);
    assertThat(getRpoState(subject, 1L, 121000L))
        .isEqualTo(SCMDRReplicationManager.RPOState.OK);
  }

  @Test
  void criticalRpoWithStalledProgressReassignsOpenAssignmentToCleanTarget() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setRpoReassignmentEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofHours(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0).toBuilder()
        .build());

    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.STREAMING), 1000L),
        1000L)).isTrue();
    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 119000L, 1000L,
            source, oldTarget, DRContainerReplicationReportProto.Status.STREAMING, ""),
            121000L), 121000L)).isTrue();

    SCMDRReplicationAssignment reassigned = subject.getAssignment(1L);
    assertThat(reassigned.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(reassigned.getTargetDn()).isEqualTo(newTarget);
    assertThat(reassigned.getReassignmentCount()).isEqualTo(1);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> {
          assertThat(cleanup.getStaleDatanode()).isEqualTo(oldTarget);
          assertThat(cleanup.getStaleAssignmentEpoch()).isEqualTo(8L);
          assertThat(cleanup.getSupersedingAssignmentEpoch()).isEqualTo(9L);
          assertThat(cleanup.getReason()).isEqualTo(
              SCMDRStaleReplicaCleanup.Reason.REASSIGNED_RPO_BREACH);
        });
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getTarget()).isEqualTo(newTarget);
          assertThat(command.getAssignmentEpoch()).isEqualTo(9L);
        });
    assertThat(sink.targetCleanupCommands()).singleElement()
        .satisfies(command -> assertThat(command.getAssignmentEpoch())
            .isEqualTo(8L));
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
  }

  @Test
  void criticalRpoReassignmentIsDisabledByDefault() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.STREAMING), 1000L),
        1000L)).isTrue();
    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 119000L, 1000L,
            source, oldTarget, DRContainerReplicationReportProto.Status.STREAMING, ""),
            121000L), 121000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(oldTarget);
    assertThat(sink.commands()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void criticalRpoWithRecentProgressDoesNotReassign() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setRpoReassignmentEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 9L, 12L, 59000L, 1000L,
            source, oldTarget,
            DRContainerReplicationReportProto.Status.STREAMING, ""),
            60000L), 60000L)).isTrue();
    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 9L, 12L, 119000L, 1000L,
            source, oldTarget,
            DRContainerReplicationReportProto.Status.STREAMING, ""),
            121000L), 121000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(sink.commands()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void rpoReassignmentCooldownPreventsImmediateSecondReassignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setRpoReassignmentEnabled(true);
    config.setReassignmentMaxAttempts(2);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails firstTarget = targetDn("dc2");
    DatanodeDetails secondTarget = targetDn("dc2");
    DatanodeDetails thirdTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, firstTarget, secondTarget,
            thirdTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(secondTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
            .setContainerID(1L)
            .setAssignmentEpoch(8L)
            .setSourceDns(Collections.singletonList(source))
            .setTargetDn(firstTarget)
            .setSourceDataCenter("dc1")
            .setTargetDataCenter("dc2")
            .setSourceBlockCommitSequenceId(12L)
            .setState(State.OPEN)
            .setPreviousState(State.OPEN)
            .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(firstTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, firstTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED),
        2000L)).isTrue();
    assertThat(subject.handleProgressReport(secondTarget,
        withReportTime(report(1L, 9L, 0L, 12L, 3000L, source, secondTarget,
            DRContainerReplicationReportProto.Status.STREAMING), 3000L),
        3000L)).isTrue();
    assertThat(subject.handleProgressReport(secondTarget,
        withReportTime(report(1L, 9L, 0L, 12L, 121000L, 1000L,
            source, secondTarget, DRContainerReplicationReportProto.Status.STREAMING, ""),
            121000L), 121000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(secondTarget);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getAssignmentEpoch())
            .isEqualTo(9L));
    assertThat(sink.targetCleanupDatanodes()).containsExactly(firstTarget);
  }

  @Test
  void maxReassignmentCountPreventsFurtherRpoReassignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setRpoReassignmentEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignmentWithReassignmentCount(1L, 8L,
        source, oldTarget, SCMDRReplicationAssignment.State.OPEN, 1));

    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.STREAMING), 1000L),
        1000L)).isTrue();
    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 119000L, 1000L,
            source, oldTarget, DRContainerReplicationReportProto.Status.STREAMING, ""),
            121000L), 121000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(oldTarget);
    assertThat(sink.commands()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void maxReassignmentCountPreventsRejectedTargetReassignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignmentWithReassignmentCount(1L, 8L,
        source, oldTarget, SCMDRReplicationAssignment.State.OPEN, 1));

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(),
        2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(oldTarget);
    assertThat(sink.commands()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(subject.getProgressCheckpoint(1L).getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS);
  }

  @Test
  void maxReassignmentCountPreventsUnresponsiveTargetReassignment()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    when(nodeManager.getNodeStatus(oldTarget))
        .thenReturn(NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignmentWithReassignmentCount(1L, 8L,
        source, oldTarget, SCMDRReplicationAssignment.State.OPEN, 1));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(oldTarget);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getAssignmentEpoch()).isEqualTo(8L);
          assertThat(command.getTarget()).isEqualTo(oldTarget);
        });
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(subject.getProgressCheckpoint(1L).getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS);
  }

  @Test
  void reassignmentRequiredReportReassignsToCleanTarget() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    DatanodeInfo oldTargetInfo = mock(DatanodeInfo.class);
    DatanodeInfo newTargetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(oldTargetInfo.getID()).thenReturn(oldTarget.getID());
    when(newTargetInfo.getID()).thenReturn(newTarget.getID());
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    when(nodeManager.getNode(oldTarget.getID())).thenReturn(oldTargetInfo);
    when(nodeManager.getNode(newTarget.getID())).thenReturn(newTargetInfo);
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(),
        2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(newTarget);
    assertThat(subject.getAssignment(1L).getReassignmentCount())
        .isEqualTo(1);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> {
          assertThat(cleanup.getReason()).isEqualTo(
              SCMDRStaleReplicaCleanup.Reason.TARGET_CONTAINER_EXISTS);
          assertThat(cleanup.getLastCommandTime()).isEqualTo(2000L);
        });
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getTarget())
            .isEqualTo(newTarget));
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
    verify(nodeManager).checkSpaceAndRecordAllocation(newTargetInfo,
        ContainerID.valueOf(1L));
    verify(nodeManager, never()).removePendingAllocationForDatanode(oldTargetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void doesNotReassignWhenTargetSlotWasTakenAfterPlacement() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    DatanodeInfo newTargetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(newTargetInfo.getID()).thenReturn(newTarget.getID());
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    when(nodeManager.getNode(newTarget.getID())).thenReturn(newTargetInfo);
    when(nodeManager.checkSpaceAndRecordAllocation(newTargetInfo,
        ContainerID.valueOf(1L))).thenReturn(false);
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(newTarget), sink, null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.OPEN, 0));

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(), 2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    verify(nodeManager).checkSpaceAndRecordAllocation(newTargetInfo,
        ContainerID.valueOf(1L));
    verify(nodeManager, never()).removePendingAllocationForDatanode(
        any(), any());
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @Test
  void releasesNewTargetSlotWhenReassignmentPersistenceFails()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager = spy(
        SCMDRStateManagerTestUtil.newInMemoryStateManager());
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    DatanodeInfo newTargetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(newTargetInfo.getID()).thenReturn(newTarget.getID());
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    when(nodeManager.getNode(newTarget.getID())).thenReturn(newTargetInfo);
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(newTarget), sink, null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.OPEN, 0));
    doThrow(new IOException("Failed to persist reassignment"))
        .when(stateManager).reassignAssignment(any(), eq(8L), any(), any());

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(), 2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    verify(nodeManager).checkSpaceAndRecordAllocation(newTargetInfo,
        ContainerID.valueOf(1L));
    verify(nodeManager).removePendingAllocationForDatanode(newTargetInfo,
        ContainerID.valueOf(1L));
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"true,false", "true,true", "false,false", "false,true"})
  void reassignmentFailureReconcilesReservationsWithPersistedAssignment(boolean applied, boolean runtimeFailure)
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithPendingContainerTracker(oldTarget);
    DatanodeInfo oldTargetInfo = nodeManager.getNode(oldTarget.getID());
    DatanodeInfo newTargetInfo = nodeManagerWithPendingContainerTracker(newTarget).getNode(newTarget.getID());
    when(nodeManager.getNode(newTarget.getID())).thenReturn(newTargetInfo);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy())).thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    SCMDRPlacementPolicy placementPolicy = spy(placementSuccess(oldTarget));
    ContainerInfo container = container(1L, LifeCycleState.OPEN);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementPolicy, sink, null,
        stateManager, null, null, Clock.systemUTC(), false, nodeManager, containerManagerFor(container));
    SCMDRReplicationAssignment original = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(oldTarget), 12L, SCM_CONTAINER_SIZE);
    assertThat(original).isNotNull();
    assertThat(nodeManager.hasAvailableSpace(oldTargetInfo)).isFalse();
    doReturn(SCMDRPlacementPolicy.Result.success(newTarget, "dc1", "dc2"))
        .when(placementPolicy).chooseTarget(any(), any(), anyLong());
    doAnswer(invocation -> {
      if (applied) {
        invocation.callRealMethod();
      }
      if (runtimeFailure) {
        throw new IllegalStateException("Unable to decode reassignment response");
      }
      throw new IOException("Reassignment response unavailable");
    }).when(stateManager).reassignAssignment(any(), eq(original.getAssignmentEpoch()), any(), any());

    subject.handleProgressReport(oldTarget,
        report(1L, original.getAssignmentEpoch(), 0L, 12L, 1_000L, source, oldTarget, Status.REASSIGNMENT_REQUIRED)
            .toBuilder().setFailureCode("TARGET_CONTAINER_EXISTS").build(), 2_000L);

    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(applied ? newTarget : oldTarget);
    assertThat(nodeManager.hasAvailableSpace(newTargetInfo)).isEqualTo(!applied);
    assertThat(nodeManager.hasAvailableSpace(oldTargetInfo)).isEqualTo(applied);
    assertThat(sink.startTargetReplicationCommands()).hasSize(applied ? 2 : 1);
  }

  @Test
  void reassignmentSkipsTargetsWithPersistedStaleCleanupRows()
      throws IOException {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails staleTarget = targetDn("dc2");
    DatanodeDetails cleanTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, staleTarget,
            cleanTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(cleanTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget, 7L, 8L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        1000L, 1000L, 1000L).toProtobuf());

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(),
        2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(cleanTarget);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getTarget())
            .isEqualTo(cleanTarget));
  }

  @Test
  void reassignmentSkipsTargetsWithStaleDrReplicaReports() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails staleTarget = targetDn("dc2");
    DatanodeDetails cleanTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, staleTarget,
            cleanTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(cleanTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    subject.recordDrReplicaReport(staleTarget,
        drReplica(1L, 7L, ContainerReplicaProto.State.OPEN, 7L));

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(),
        2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(cleanTarget);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getTarget())
            .isEqualTo(cleanTarget));
  }

  @Test
  void repeatedBlockedReassignmentDoesNotRewriteCheckpoint() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignmentWithReassignmentCount(1L, 8L,
        source, oldTarget, SCMDRReplicationAssignment.State.OPEN, 1));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(11000L);
    SCMDRProgressCheckpoint firstCheckpoint =
        subject.getProgressCheckpoint(1L);

    subject.reconcileAssignments(12000L);

    SCMDRProgressCheckpoint secondCheckpoint =
        subject.getProgressCheckpoint(1L);
    assertThat(secondCheckpoint.getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS);
    assertThat(secondCheckpoint.getCheckpointTime())
        .isEqualTo(firstCheckpoint.getCheckpointTime());
    assertThat(secondCheckpoint.getLastReportReceivedTime())
        .isEqualTo(firstCheckpoint.getLastReportReceivedTime());
  }

  @Test
  void unresponsiveTargetReassignsToCleanTarget() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(newTarget);
    assertThat(subject.getAssignment(1L).getReassignmentCount())
        .isEqualTo(1);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getReason()).isEqualTo(
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE));
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getTarget())
            .isEqualTo(newTarget));
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
  }

  @Test
  void startAssignmentRetryDoesNotDelayUnresponsiveReassignment()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(2000L);
    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(newTarget);
    assertThat(sink.startTargetReplicationCommands())
        .extracting(DRStartTargetContainerReplicationCommand::getTarget)
        .containsExactly(oldTarget, newTarget);
  }

  @Test
  void staleProgressResendsOpenAssignmentToWritableTarget() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, target);
    SCMDRReplicationManager subject =
        newManager(config, placementFailure("no clean target"), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, target));

    subject.reconcileAssignments(2000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(target);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getAssignmentEpoch()).isEqualTo(8L);
          assertThat(command.getTarget()).isEqualTo(target);
        });
  }

  @Test
  void staleProgressResendsClosedCatchingUpAssignment() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, target);
    SCMDRReplicationManager subject =
        newManager(config, placementFailure("no clean target"), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, target));

    subject.reconcileAssignments(2000L);

    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getAssignmentEpoch())
            .isEqualTo(8L));
  }

  @Test
  void startAssignmentRetryIsRateLimitedAndSuppressedByFreshProgress()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, target);
    SCMDRReplicationManager subject =
        newManager(config, placementFailure("no clean target"), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, target));

    subject.reconcileAssignments(2000L);
    subject.reconcileAssignments(2500L);

    assertThat(sink.startTargetReplicationCommands()).hasSize(1);

    subject.reconcileAssignments(3000L);

    assertThat(sink.startTargetReplicationCommands()).hasSize(2);

    stateManager.putProgress(new SCMDRProgressState.Builder()
        .setContainerID(1L)
        .setTargetDatanodeUuid(target.getUuidString())
        .setAssignmentEpoch(8L)
        .setDurableBlockCommitSequenceId(10L)
        .setSourceBlockCommitSequenceId(12L)
        .setLastDurableUpdateTime(1000L)
        .setReportTime(3000L)
        .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
        .build());
    subject.reconcileAssignments(3500L);

    assertThat(sink.startTargetReplicationCommands()).hasSize(2);
  }

  @Test
  void automaticShadowSuppressesStartAssignmentRetry() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRPlacementPolicy placementPolicy =
        spy(placementFailure("no clean target"));
    doReturn(true).when(placementPolicy).isAutoShadowedMapping("dc1");
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink, null, stateManager, null,
            null, Clock.systemUTC(), false, nodeManagerFor(source, target),
            null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, target));

    subject.reconcileAssignments(2000L);

    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @Test
  void staleProgressDoesNotResendToNonWritableTarget() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, target);
    when(nodeManager.getNodeStatus(target)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.DECOMMISSIONING,
        HddsProtos.NodeState.HEALTHY));
    SCMDRReplicationManager subject =
        newManager(config, placementFailure("no clean target"), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, target));

    subject.reconcileAssignments(2000L);

    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void unhealthyPromotingTargetReassignsAsClosedCatchingUp()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.STALE));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 0));

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(11000L);

    SCMDRReplicationAssignment reassigned = subject.getAssignment(1L);
    assertThat(reassigned.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(reassigned.getTargetDn()).isEqualTo(newTarget);
    assertThat(reassigned.getState()).isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(reassigned.getPreviousState()).isEqualTo(State.PROMOTING);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getTarget())
            .isEqualTo(newTarget));
    assertThat(sink.fullCopies()).isEmpty();
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
  }

  @Test
  void nonWritablePromotingTargetReassignsAsClosedCatchingUp()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.DECOMMISSIONING,
        HddsProtos.NodeState.HEALTHY));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 0));

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(11000L);

    SCMDRReplicationAssignment reassigned = subject.getAssignment(1L);
    assertThat(reassigned.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(reassigned.getTargetDn()).isEqualTo(newTarget);
    assertThat(reassigned.getState()).isEqualTo(State.CLOSED_CATCHING_UP);
  }

  @Test
  void persistedReassignmentDoesNotRetryStaleAssignmentAfterSendFailure()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    List<SCMCommand<?>> attemptedCommands = new ArrayList<>();
    SCMDRReplicationManager.CommandSink sink = (target, command) -> {
      attemptedCommands.add(command);
      if (target.equals(newTarget) &&
          command instanceof DRStartTargetContainerReplicationCommand) {
        throw new RuntimeException("new target command send failed");
      }
    };
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.DEAD));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 0));

    subject.reconcileAssignments(1000L);
    attemptedCommands.clear();
    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
    assertThat(attemptedCommands)
        .noneMatch(command -> command instanceof DRPromoteTargetContainerCommand);
  }

  @Test
  void leadershipLossResetsTargetUnhealthyTimer() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.STALE));
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(false);
    when(context.isInSafeMode()).thenReturn(false);
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, context, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 0));

    subject.reconcileAssignments(1000L);
    subject.notifyStatusChanged();
    setField(subject, "serviceStatus", SCMService.ServiceStatus.RUNNING);

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();

    subject.reconcileAssignments(21000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
  }

  @Test
  void unhealthyFallbackTargetReassignsAndContinuesFallback()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.DEAD));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.FALLBACK_COPY_PENDING, 0));

    setFallbackSources(subject, 1L, 12L, source);

    subject.reconcileAssignments(1000L);
    DatanodeDetails replacementSource = sourceDn("dc1");
    setFallbackSources(subject, 1L, 12L, replacementSource);
    subject.reconcileAssignments(11000L);

    SCMDRReplicationAssignment reassigned = subject.getAssignment(1L);
    assertThat(reassigned.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(reassigned.getTargetDn()).isEqualTo(newTarget);
    assertThat(reassigned.getState()).isEqualTo(State.FALLBACK_COPY_PENDING);
    assertThat(reassigned.getPreviousState())
        .isEqualTo(State.FALLBACK_COPY_PENDING);
    assertThat(sink.fullCopyTargets())
        .containsExactly(oldTarget, newTarget);
    assertThat(sink.fullCopies().get(1).getSourceDatanodes()).containsExactly(replacementSource);
    assertThat(reassigned.getSourceDns()).containsExactly(source);
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
  }

  @Test
  void healthyPromotingTargetResetsUnhealthyTimer() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget))
        .thenReturn(
            NodeStatus.valueOf(HddsProtos.NodeOperationalState.IN_SERVICE,
                HddsProtos.NodeState.STALE),
            NodeStatus.inServiceHealthy(),
            NodeStatus.valueOf(HddsProtos.NodeOperationalState.IN_SERVICE,
                HddsProtos.NodeState.STALE),
            NodeStatus.valueOf(HddsProtos.NodeOperationalState.IN_SERVICE,
                HddsProtos.NodeState.STALE));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 0));

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(11000L);
    subject.reconcileAssignments(12000L);
    subject.reconcileAssignments(21000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);

    subject.reconcileAssignments(22000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
  }

  @Test
  void replacementAssignmentGetsNewTargetUnhealthyTimeout() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReassignmentMaxAttempts(2);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails replacementTarget = targetDn("dc2");
    DatanodeDetails nextTarget = targetDn("dc2");
    NodeManager nodeManager =
        nodeManagerFor(source, oldTarget, replacementTarget, nextTarget);
    NodeStatus dead = NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.DEAD);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(dead);
    when(nodeManager.getNodeStatus(replacementTarget)).thenReturn(dead);
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(nextTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    SCMDRReplicationAssignment oldAssignment = assignment(1L, 8L, source,
        oldTarget, 12L, State.FALLBACK_COPY_PENDING, 0);
    recordAssignment(subject, oldAssignment);

    subject.reconcileAssignments(1000L);
    SCMDRReplicationAssignment replacement = oldAssignment.toBuilder()
        .setAssignmentEpoch(9L)
        .setTargetDn(replacementTarget)
        .setState(State.FALLBACK_COPY_PENDING)
        .setCreatedTime(2000L)
        .setStateEnterTime(2000L)
        .setPreviousState(State.FALLBACK_COPY_PENDING)
        .setPreviousStateEnterTime(oldAssignment.getStateEnterTime())
        .setUpdatedTime(2000L)
        .setReassignmentCount(1)
        .build();
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(
        1L, oldTarget, 8L, 9L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        2000L, 2000L, 2000L);
    stateManager.reassignAssignment(
        HddsProtos.ContainerID.newBuilder().setId(1L).build(), 8L,
        replacement.toProtobuf(), cleanup.toProtobuf());

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(replacementTarget);

    subject.reconcileAssignments(21000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(10L);
    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(nextTarget);
  }

  @Test
  void targetHealthLookupFailureResetsUnhealthyTimeout() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    NodeStatus dead = NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.DEAD);
    when(nodeManager.getNodeStatus(oldTarget))
        .thenReturn(dead)
        .thenThrow(new IllegalStateException("lookup failed"))
        .thenReturn(dead, dead);
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 0));

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(11000L);
    subject.reconcileAssignments(12000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);

    subject.reconcileAssignments(22000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(newTarget);
  }

  @Test
  void blockedFallbackReassignmentStillRetriesFallback() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    RecordingCommandSink sink = new RecordingCommandSink();
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.DEAD));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.FALLBACK_COPY_PENDING, 1));

    setFallbackSources(subject, 1L, 12L, source);

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(subject.getProgressCheckpoint(1L).getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS);
    assertThat(sink.fullCopyTargets())
        .containsExactly(oldTarget, oldTarget);
  }

  @Test
  void blockedPromotingReassignmentStillRetriesPromotion() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(1));
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    RecordingCommandSink sink = new RecordingCommandSink();
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.DEAD));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        State.PROMOTING, 1));

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(subject.getProgressCheckpoint(1L).getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS);
    assertThat(sink.drPromoteCommands()).hasSize(2);
  }

  @Test
  void targetInAdminStateDoesNotReassignWhileResponsive()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.DECOMMISSIONING,
        HddsProtos.NodeState.HEALTHY));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(2000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(oldTarget);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void staleTargetWaitsForUnresponsiveTimeoutBeforeReassignment()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, oldTarget, newTarget);
    when(nodeManager.getNodeStatus(oldTarget)).thenReturn(NodeStatus.valueOf(
        HddsProtos.NodeOperationalState.IN_SERVICE,
        HddsProtos.NodeState.STALE));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, null, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(2000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(sink.commands()).isEmpty();

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn()).isEqualTo(newTarget);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getReason()).isEqualTo(
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE));
  }

  @Test
  void unresponsiveTargetDoesNotReassignToCurrentTarget() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(oldTarget), sink, null, stateManager,
            null, null, Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    stateManager.putProgress(progress(1L, 8L, 10L, 12L, oldTarget));

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
    assertThat(subject.getProgressCheckpoint(1L).getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET);
  }

  @Test
  void targetWithoutAnyProgressReportReassignsToCleanTarget() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignmentWithStateEnterTime(1L, 8L, source,
        oldTarget, SCMDRReplicationAssignment.State.OPEN, 1000L));

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(sink.commands()).isEmpty();

    subject.reconcileAssignments(21000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(9L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(newTarget);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getReason()).isEqualTo(
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE));
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getTarget())
            .isEqualTo(newTarget));
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
  }

  @Test
  void missingProgressAfterRestartDoesNotImmediatelyReassignOldAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignmentWithStateEnterTime(1L, 8L, source,
        oldTarget, SCMDRReplicationAssignment.State.OPEN, 1000L));

    subject.reconcileAssignments(11000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void leadershipLossResetsMissingProgressTimer() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(false);
    when(context.isInSafeMode()).thenReturn(false);
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null,
            stateManager, null, context, Clock.systemUTC(), false, nodeManager,
            null);
    recordAssignment(subject, assignmentWithStateEnterTime(1L, 8L, source,
        oldTarget, SCMDRReplicationAssignment.State.OPEN, 1000L));

    subject.reconcileAssignments(11000L);
    subject.notifyStatusChanged();
    setField(subject, "serviceStatus", SCMService.ServiceStatus.RUNNING);

    subject.reconcileAssignments(21000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();

    subject.reconcileAssignments(31000L);

    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(9L);
  }

  @Test
  void noCleanTargetKeepsAssignmentAndPersistsBlockedCheckpoint()
      throws IOException {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setRpoReassignmentEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementFailure("no clean target"), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.STREAMING), 1000L),
        1000L)).isTrue();
    assertThat(subject.handleProgressReport(oldTarget,
        withReportTime(report(1L, 8L, 10L, 12L, 119000L, 1000L,
            source, oldTarget, DRContainerReplicationReportProto.Status.STREAMING, ""),
            121000L), 121000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(sink.commands()).isEmpty();
    SCMDRProgressCheckpoint checkpoint =
        stateManager.getProgressCheckpoint(ContainerID.valueOf(1L));
    assertThat(checkpoint.getFailureCode()).isEqualTo(
        SCMDRProgressCheckpoint.FailureCode
            .REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET);
    assertThat(getReport(subject, 10, 121000L).getTopLaggingContainers())
        .singleElement()
        .satisfies(entry -> {
          assertThat(entry.getFailureCode()).isEqualTo(
              "REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET");
          assertThat(entry.getMessage()).isEqualTo("no clean target");
        });
  }

  @Test
  void fallbackRequiredProgressIsNotReassignedForCriticalRpo() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setRpoReassignmentEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject =
        newManager(config, placementSuccess(newTarget), sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, oldTarget, 0L,
        SCMDRReplicationAssignment.State.OPEN, 0));
    subject.recordDrReplicaReport(oldTarget,
        drReplica(1L, 3L, ContainerReplicaProto.State.OPEN));

    setFallbackSources(subject, 1L, 12L, source);

    assertThat(subject.handleProgressReport(oldTarget, report(1L, 8L, 3L, 12L, 119000L,
        1000L, source, oldTarget,
        DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
        "DELTA_GAP").toBuilder()
        .setLastDurableUpdateTime(1000L)
        .build(), 121000L)).isTrue();

    assertThat(subject.getAssignment(1L).getAssignmentEpoch())
        .isEqualTo(8L);
    assertThat(subject.getAssignment(1L).getTargetDn())
        .isEqualTo(oldTarget);
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
    assertThat(sink.fallbackCopyTargets()).containsExactly(oldTarget);
  }

  @Test
  void checkpointsNoMoreOftenThanConfiguredInterval() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject =
        newManager(config, null, (target, command) -> { },
            null, stateManager, null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(3L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(12L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 1000L), 2000L)).isTrue();
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 11L, 13L, 2000L), 31000L)).isTrue();
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 12L, 14L, 3000L), 32000L)).isTrue();

    SCMDRProgressCheckpoint checkpoint = stateManager.getProgressCheckpoint(
        ContainerID.valueOf(1L));
    assertThat(checkpoint).isNotNull();
    assertThat(checkpoint.getDurableBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(getProgress(subject, 1L).getLastCheckpointTime())
        .isEqualTo(32000L);
  }

  @Test
  void checkpointsCaughtUpClosedWithoutWaitingForInterval() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject =
        newManager(config, null, (target, command) -> { },
            null, stateManager, null);

    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(3L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(12L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 1000L), 2000L)).isTrue();
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 12L, 12L, 3000L,
            DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED, ""),
        3000L)).isTrue();

    SCMDRProgressCheckpoint checkpoint = stateManager.getProgressCheckpoint(
        ContainerID.valueOf(1L));
    assertThat(checkpoint).isNotNull();
    assertThat(checkpoint.getDurableBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(checkpoint.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.CAUGHT_UP_CLOSED);
    assertThat(getProgress(subject, 1L).getLastCheckpointTime())
        .isEqualTo(3000L);
  }

  @Test
  void checkpointsFallbackRequiredWithoutWaitingForInterval() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject =
        newManager(config, null, (target, command) -> { },
            null, stateManager, null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(3L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(12L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 1000L), 2000L)).isTrue();
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 3000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 3000L)).isTrue();

    SCMDRProgressCheckpoint checkpoint = stateManager.getProgressCheckpoint(
        ContainerID.valueOf(1L));
    assertThat(checkpoint).isNotNull();
    assertThat(checkpoint.getDurableBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(checkpoint.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED);
    assertThat(checkpoint.getFailureCode())
        .isEqualTo(SCMDRProgressCheckpoint.FailureCode.DELTA_GAP);
    assertThat(getProgress(subject, 1L).getLastCheckpointTime())
        .isEqualTo(3000L);
  }

  @Test
  void disabledProgressReportsOnlyUpdateVolatileState() {
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink commandSink = new RecordingCommandSink();
    SCMDRReplicationManager subject =
        newManager(config(), null, commandSink, null,
            stateManager, null);

    SCMDRReplicationAssignment assignment =
        recordOpenAssignment(subject, 1L, 3L, 12L);
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 2000L)).isTrue();

    assertThat(getProgress(subject, 1L)).isNotNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .isNull();
    assertThat(commandSink.commands()).isEmpty();
  }

  @Test
  void disabledProgressReportDoesNotStartPromotion() {
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config(), null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 3L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L), 2000L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void safeModeProgressReportsOnlyUpdateVolatileState() {
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject =
        newManager(config(), null, (target, command) -> { },
            null, stateManager, null,
            safeModeContext());

    SCMDRReplicationAssignment assignment =
        recordOpenAssignment(subject, 1L, 3L, 12L);
    assertThat(subject.handleProgressReport(assignment.getTargetDn(),
        report(assignment, 10L, 12L, 1000L), 2000L)).isTrue();

    assertThat(getProgress(subject, 1L)).isNotNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .isNull();
  }

  @Test
  void safeModeContainerReportsDoNotAdvanceLifecycleOrPromote() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject =
        newManager(config, null, sink, null,
            null, null, safeModeContext());
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(0L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    assertThat(subject.handleProgressReport(target,
        report(1L, 7L, 7L, 7L, 1000L, source, target,
            DRContainerReplicationReportProto.Status.STREAMING), 2000L))
        .isTrue();

    subject.handleSourceContainerState(container(1L,
        HddsProtos.LifeCycleState.CLOSED));

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(sink.commands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({
      "false, true, false, 0",
      "true, false, false, 0",
      "true, true, true, 0",
      "true, true, false, 10000"
  })

  @Test
  void reportSummarizesCriticalCountsAndSamples() {
    SCMDRReplicationManager subject = newManager(config());
    SCMDRReplicationAssignment assignment1 =
        recordOpenAssignment(subject, 1L, 3L, 12L);
    SCMDRReplicationAssignment assignment2 =
        recordOpenAssignment(subject, 2L, 3L, 30L);
    SCMDRReplicationAssignment assignment3 =
        recordOpenAssignment(subject, 3L, 3L, 50L);
    assertThat(subject.handleProgressReport(assignment1.getTargetDn(),
        report(assignment1, 10L, 12L, 1000L), 2000L)).isTrue();
    assertThat(subject.handleProgressReport(assignment2.getTargetDn(),
        report(assignment2, 20L, 30L, 31000L), 32000L)).isTrue();
    assertThat(subject.handleProgressReport(assignment3.getTargetDn(),
        report(assignment3, 40L, 50L, 116000L), 117000L)).isTrue();

    SCMDRReport report = getReport(subject, 1, 121000L);

    assertThat(report.isEnabled()).isFalse();
    assertThat(report.getMaxRpoLagMillis()).isEqualTo(120000L);
    assertThat(report.getCriticalCount()).isEqualTo(1);
    assertThat(report.getWarningCount()).isEqualTo(1);
    assertThat(report.getTopLaggingContainers()).hasSize(1);
    assertThat(report.getTopLaggingContainers().get(0).getContainerID())
        .isEqualTo(1L);
    assertThat(report.getTopLaggingContainers().get(0).getRpoLagMillis())
        .isEqualTo(120000L);
    assertThat(report.getTopLaggingContainers().get(0)
        .getDurableBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(report.getTopLaggingContainers().get(0)
        .getSourceBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(report.getTopLaggingContainers().get(0)
        .getOldestUnrecoveredPutBlockTime()).isEqualTo(1000L);
    assertThat(report.getTopLaggingContainers().get(0)
        .getLastProgressReportTime()).isEqualTo(1001L);
    assertThat(report.getTopLaggingContainers().get(0)
        .getFailureCode()).isEmpty();
    assertThat(report.getCriticalContainerSample()).extracting(
        SCMDRReport.Entry::getContainerID).containsExactly(1L);
    assertThat(report.getWarningContainerSample()).extracting(
        SCMDRReport.Entry::getContainerID).containsExactly(2L);
  }

  @Test
  void reportLimitsCriticalContainerSamplesAndOrdersLagTiesByContainer() {
    SCMDRReplicationManager subject = newManager(config());
    for (long containerID = 1L;
        containerID <= SCMDRReport.SAMPLE_LIMIT + 1; containerID++) {
      SCMDRReplicationAssignment assignment =
          recordOpenAssignment(subject, containerID, 1L, 100L);
      assertThat(subject.handleProgressReport(assignment.getTargetDn(),
          report(assignment, 0L, 100L, 1L), 2_000_000L)).isTrue();
    }

    SCMDRReport report = getReport(subject, 0, 2_000_000L);

    assertThat(report.getCriticalContainerSample()).hasSize(
        SCMDRReport.SAMPLE_LIMIT);
    assertThat(report.getCriticalContainerSample().get(0).getContainerID())
        .isEqualTo(1L);
    assertThat(report.getCriticalContainerSample()
        .get(SCMDRReport.SAMPLE_LIMIT - 1).getContainerID()).isEqualTo(100L);
  }

  @Test
  void singleContainerReportUsesVolatileProgressWithoutCheckpoint() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source, target,
        100L, State.OPEN, 0);
    SCMDRProgressState progress = progress(1L, 7L, 80L, 100L, target);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(assignment);
    when(stateManager.getProgress(ContainerID.valueOf(1L)))
        .thenReturn(progress);
    SCMDRReplicationManager subject =
        newManager(config(), null, (targetDn, command) -> { }, null,
            stateManager, null);

    SCMDRReport report = subject.getReport(1L);

    assertThat(report.getTopLaggingContainers()).singleElement()
        .satisfies(entry -> {
          assertThat(entry.getContainerID()).isEqualTo(1L);
          assertThat(entry.getDurableBlockCommitSequenceId()).isEqualTo(80L);
          assertThat(entry.getSourceBlockCommitSequenceId()).isEqualTo(100L);
          assertThat(entry.getLifecycleState()).isEqualTo(State.OPEN.name());
        });
  }

  @Test
  void singleContainerReportUsesAssignmentWithoutProgress() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source, target,
        100L, State.OPEN, 0);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(assignment);
    SCMDRReplicationManager subject =
        newManager(config(), null, (targetDn, command) -> { }, null,
            stateManager, null);

    SCMDRReport report = subject.getReport(1L);

    assertThat(report.getTopLaggingContainers()).singleElement()
        .satisfies(entry -> {
          assertThat(entry.getContainerID()).isEqualTo(1L);
          assertThat(entry.getRpoState())
              .isEqualTo(SCMDRReplicationManager.RPOState.UNKNOWN);
          assertThat(entry.getSourceBlockCommitSequenceId()).isEqualTo(100L);
          assertThat(entry.getLifecycleState()).isEqualTo(State.OPEN.name());
        });
  }

  @Test
  void reconciliationUpdatesMetricsSnapshot() {
    SCMDRMetrics metrics = SCMDRMetrics.create();
    try {
      TestSCMDRReplicationConfig config = config();
      config.setEnabled(true);
      config.setTargetUnresponsiveTimeout(Duration.ofDays(1));
      SCMDRReplicationManager subject =
          newManager(config, null, (target, command) -> { }, metrics);
      SCMDRReplicationAssignment assignment =
          recordOpenAssignment(subject, 1L, 3L, 12L);
      assertThat(subject.handleProgressReport(assignment.getTargetDn(),
          report(assignment, 10L, 12L, 1000L), 2000L)).isTrue();

      subject.reconcileAssignments(121000L);

      assertThat(metrics.getMaxRpoLagMillis()).isEqualTo(120000L);
      assertThat(metrics.getCriticalContainerCount()).isEqualTo(1L);
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void reconciliationUpdatesServiceTelemetryLifecycleAndBlockerMetrics()
      throws IOException {
    SCMDRMetrics metrics = SCMDRMetrics.create();
    try {
      TestSCMDRReplicationConfig config = config();
      config.setEnabled(true);
      config.setTargetUnresponsiveTimeout(Duration.ofDays(1));
      SCMDRStateManager stateManager =
          SCMDRStateManagerTestUtil.newInMemoryStateManager();
      SCMDRReplicationManager subject = newRunningManagerWithoutReissue(
          config, null, (target, command) -> { }, metrics, stateManager, null);
      DatanodeDetails source = sourceDn("dc1");
      DatanodeDetails target = targetDn("dc2");
      recordAssignment(subject, assignment(1L, 3L, source, target, 100L,
          State.OPEN, 0));
      recordAssignment(subject, assignment(2L, 3L, source, target, 100L,
          State.CLOSED_CATCHING_UP, 0));
      recordAssignment(subject, assignment(3L, 3L, source, target, 100L,
          State.PROMOTING, 0));
      recordAssignment(subject, assignment(4L, 3L, source, target, 100L,
          State.PROMOTED, 0));
      recordAssignment(subject, assignment(5L, 3L, source, target, 100L,
          State.FALLBACK_COPY_PENDING, 0));
      recordAssignment(subject, assignment(6L, 3L, source, target, 100L,
          State.OPEN, 0));
      recordAssignment(subject, assignment(7L, 3L, source, target, 100L,
          State.CLOSED_CATCHING_UP, 0));
      stateManager.putProgress(progress(2L, 3L, 100L, 100L, target));
      stateManager.putProgressCheckpoint(checkpoint(6L, 3L,
          target.getUuidString(), 100L, Status.STREAMING).toProtobuf()
          .toBuilder()
          .setFailureCode(SCMDRProtocol.SCMDRProgressCheckpointProto
              .FailureCode.REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET)
          .build());
      stateManager.putProgressCheckpoint(checkpoint(7L, 3L,
          target.getUuidString(), 100L, Status.STREAMING).toProtobuf()
          .toBuilder()
          .setFailureCode(SCMDRProtocol.SCMDRProgressCheckpointProto
              .FailureCode.REASSIGNMENT_BLOCKED_MAX_ATTEMPTS)
          .build());
      stateManager.putProgress(progress(6L, 3L, 100L, 100L, target).toBuilder()
          .setOldestUnrecoveredPutBlockTime(1_000L)
          .setReportTime(5_000L)
          .build());

      subject.reconcileAssignments(2_000L);

      assertThat(metrics.getDrEnabled()).isEqualTo(1L);
      assertThat(metrics.getDrReconciliationRunnable()).isEqualTo(1L);
      assertThat(metrics.getUnknownRpoContainerCount()).isEqualTo(4L);
      assertThat(metrics.getMissingProgressContainerCount()).isEqualTo(2L);
      assertThat(metrics.getOpenAssignmentCount()).isEqualTo(2L);
      assertThat(metrics.getClosedCatchingUpAssignmentCount()).isEqualTo(2L);
      assertThat(metrics.getPromotingAssignmentCount()).isEqualTo(1L);
      assertThat(metrics.getPromotedAssignmentCount()).isEqualTo(1L);
      assertThat(metrics.getFallbackCopyPendingAssignmentCount()).isEqualTo(1L);
      assertThat(metrics.getReassignmentBlockedNoCleanTargetCount())
          .isEqualTo(1L);
      assertThat(metrics.getReassignmentBlockedMaxAttemptsCount())
          .isEqualTo(1L);

      stateManager.putProgressCheckpoint(checkpoint(6L, 3L,
          target.getUuidString(), 100L, Status.STREAMING).toProtobuf());
      subject.reconcileAssignments(3_000L);

      assertThat(metrics.getReassignmentBlockedNoCleanTargetCount()).isZero();
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void reconciliationUsesPostTransitionAssignmentsForLifecycleMetrics()
      throws IOException {
    SCMDRMetrics metrics = SCMDRMetrics.create();
    try {
      TestSCMDRReplicationConfig config = config();
      config.setEnabled(true);
      SCMDRStateManager stateManager =
          SCMDRStateManagerTestUtil.newInMemoryStateManager();
      SCMDRReplicationManager subject = newRunningManagerWithoutReissue(
          config, null, (target, command) -> { }, metrics, stateManager, null);
      DatanodeDetails source = sourceDn("dc1");
      DatanodeDetails target = targetDn("dc2");
      SCMDRReplicationAssignment assignment = assignment(1L, 9L, source,
          target, 100L, State.OPEN, 0);
      recordAssignment(subject, assignment);
      stateManager.putProgressCheckpoint(checkpoint(1L, 9L,
          target.getUuidString(), 0L,
          DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED)
          .toProtobuf());

      subject.reconcileAssignments(2_000L);

      assertThat(metrics.getOpenAssignmentCount()).isZero();
      assertThat(metrics.getFallbackCopyPendingAssignmentCount()).isEqualTo(1L);
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void reportDoesNotUpdateMetricsSnapshot() {
    SCMDRMetrics metrics = SCMDRMetrics.create();
    try {
      SCMDRReplicationManager subject =
          newManager(config(), null, (target, command) -> { }, metrics);
      SCMDRReplicationAssignment assignment =
          recordOpenAssignment(subject, 1L, 3L, 12L);
      assertThat(subject.handleProgressReport(assignment.getTargetDn(),
          report(assignment, 10L, 12L, 1000L), 2000L)).isTrue();

      getReport(subject, 1, 121000L);

      assertThat(metrics.getMaxRpoLagMillis()).isZero();
      assertThat(metrics.getCriticalContainerCount()).isZero();
    } finally {
      SCMDRMetrics.unRegister();
    }
  }

  @Test
  void reportUsesPersistedCheckpointsAfterRestart() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.CLOSED_CATCHING_UP)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    SCMDRProgressCheckpoint checkpoint = checkpoint(1L, 7L,
        target.getUuidString(), 60L,
        DRContainerReplicationReportProto.Status.STREAMING);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Collections.singletonList(assignment));
    when(stateManager.getProgressCheckpoints())
        .thenReturn(Collections.singletonList(checkpoint));
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(assignment);
    SCMDRReplicationManager subject =
        newManager(config(), null,
            (targetDn, command) -> { }, null, stateManager, null);

    SCMDRReport report = getReport(subject, 10, 121000L);

    assertThat(report.getPromotionPendingCount()).isEqualTo(1);
    assertThat(report.getTopLaggingContainers()).singleElement()
        .satisfies(entry -> {
          assertThat(entry.getContainerID()).isEqualTo(1L);
          assertThat(entry.getDurableBlockCommitSequenceId()).isEqualTo(60L);
          assertThat(entry.getSourceBlockCommitSequenceId()).isEqualTo(100L);
          assertThat(entry.getTarget()).isNotEmpty();
          assertThat(entry.getTargetDataCenter()).isEqualTo("dc2");
        });
  }

  @Test
  void reportFiltersRowsButCountsAllLifecycleStates() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment open = assignmentWithStateEnterTime(1L, 7L,
        source, target, SCMDRReplicationAssignment.State.OPEN, 100L);
    SCMDRReplicationAssignment promoting = assignmentWithStateEnterTime(2L, 8L,
        source, target, SCMDRReplicationAssignment.State.PROMOTING, 200L);
    SCMDRReplicationAssignment promoted = assignmentWithStateEnterTime(3L, 9L,
        source, target, SCMDRReplicationAssignment.State.PROMOTED, 300L);
    SCMDRReplicationAssignment fallbackCopy = assignmentWithStateEnterTime(5L,
        11L, source, target,
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING, 500L);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Arrays.asList(open, promoting, promoted, fallbackCopy));
    when(stateManager.getProgressCheckpoints()).thenReturn(Arrays.asList(
        checkpoint(1L, 7L, target.getUuidString(), 60L,
            DRContainerReplicationReportProto.Status.STREAMING),
        checkpoint(2L, 8L, target.getUuidString(), 70L,
            DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED),
        checkpoint(3L, 9L, target.getUuidString(), 80L,
            DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED),
        checkpoint(5L, 11L, target.getUuidString(), 0L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED)));
    when(stateManager.getAssignment(ContainerID.valueOf(1L))).thenReturn(open);
    when(stateManager.getAssignment(ContainerID.valueOf(2L)))
        .thenReturn(promoting);
    when(stateManager.getAssignment(ContainerID.valueOf(3L)))
        .thenReturn(promoted);
    when(stateManager.getAssignment(ContainerID.valueOf(5L)))
        .thenReturn(fallbackCopy);
    SCMDRReplicationManager subject =
        newManager(config(), null,
            (targetDn, command) -> { }, null, stateManager, null);

    SCMDRReport active = getReport(subject, 10, 121000L);

    assertThat(active.getOpenCount()).isEqualTo(1);
    assertThat(active.getPromotingCount()).isEqualTo(1);
    assertThat(active.getPromotedCount()).isEqualTo(1);
    assertThat(active.getFallbackCopyPendingCount()).isEqualTo(1);
    assertThat(active.getTopLaggingContainers()).extracting(
        SCMDRReport.Entry::getContainerID)
        .containsExactlyInAnyOrder(1L, 2L, 5L);

    SCMDRReport all = subject.getReport(10, Integer.MAX_VALUE,
        Integer.MAX_VALUE, 121000L,
        SCMDRReplicationManager.ReportFilter.ALL, Collections.emptySet());

    assertThat(all.getTopLaggingContainers()).extracting(
        SCMDRReport.Entry::getContainerID)
        .containsExactlyInAnyOrder(1L, 2L, 3L, 5L);
    assertThat(all.getTopLaggingContainers()).anySatisfy(entry -> {
      assertThat(entry.getContainerID()).isEqualTo(3L);
      assertThat(entry.getLifecycleState())
          .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED.name());
    });

    SCMDRReport stateOnly = subject.getReport(10, Integer.MAX_VALUE,
        Integer.MAX_VALUE, 121000L,
        SCMDRReplicationManager.ReportFilter.STATES,
        EnumSet.of(SCMDRReplicationAssignment.State.PROMOTING));

    assertThat(stateOnly.getTopLaggingContainers()).singleElement()
        .satisfies(entry -> assertThat(entry.getContainerID()).isEqualTo(2L));
  }

  @Test
  void reportSortsBySeverityThenOldestStateThenContainerID() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment warningOlder = assignmentWithStateEnterTime(1L,
        7L, source, target, SCMDRReplicationAssignment.State.OPEN, 10L);
    SCMDRReplicationAssignment criticalNewer = assignmentWithStateEnterTime(2L,
        8L, source, target, SCMDRReplicationAssignment.State.OPEN, 30L);
    SCMDRReplicationAssignment criticalOlder = assignmentWithStateEnterTime(3L,
        9L, source, target, SCMDRReplicationAssignment.State.OPEN, 20L);
    SCMDRReplicationAssignment criticalOlderTie =
        assignmentWithStateEnterTime(4L, 10L, source, target,
            SCMDRReplicationAssignment.State.OPEN, 20L);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments()).thenReturn(Arrays.asList(warningOlder,
        criticalNewer, criticalOlder, criticalOlderTie));
    when(stateManager.getProgressCheckpoints()).thenReturn(Arrays.asList(
        checkpoint(1L, 7L, target.getUuidString(), 60L,
            DRContainerReplicationReportProto.Status.STREAMING, 100_000L),
        checkpoint(2L, 8L, target.getUuidString(), 60L,
            DRContainerReplicationReportProto.Status.STREAMING, 70_000L),
        checkpoint(3L, 9L, target.getUuidString(), 60L,
            DRContainerReplicationReportProto.Status.STREAMING, 80_000L),
        checkpoint(4L, 10L, target.getUuidString(), 60L,
            DRContainerReplicationReportProto.Status.STREAMING, 80_000L)));
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(warningOlder);
    when(stateManager.getAssignment(ContainerID.valueOf(2L)))
        .thenReturn(criticalNewer);
    when(stateManager.getAssignment(ContainerID.valueOf(3L)))
        .thenReturn(criticalOlder);
    when(stateManager.getAssignment(ContainerID.valueOf(4L)))
        .thenReturn(criticalOlderTie);
    SCMDRReplicationManager subject =
        newManager(config(), null,
            (targetDn, command) -> { }, null, stateManager, null);

    SCMDRReport report = getReport(subject, 10, 200_000L);

    assertThat(report.getTopLaggingContainers()).extracting(
        SCMDRReport.Entry::getContainerID).containsExactly(3L, 4L, 2L, 1L);
  }

  @Test
  void reissuesPersistedAssignmentsAfterSafeModeExit() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    // OPEN assignment will trigger reissue command
    SCMDRReplicationAssignment open = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    // CLOSED_CATCHING_UP will trigger reissue command
    SCMDRReplicationAssignment closed = new SCMDRReplicationAssignment.Builder()
        .setContainerID(2L)
        .setAssignmentEpoch(8L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(200L)
        .setState(State.CLOSED_CATCHING_UP)
        .setPreviousState(State.OPEN)
        .build();
    // PROMOTING will trigger reissue command
    SCMDRReplicationAssignment promoting = new SCMDRReplicationAssignment.Builder()
        .setContainerID(3L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(300L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    // PROMOTED will not trigger reissue command since it is terminal
    SCMDRReplicationAssignment promoted = new SCMDRReplicationAssignment.Builder()
        .setContainerID(4L)
        .setAssignmentEpoch(10L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(400L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    // FALLBACK_COPY_PENDING will trigger reissue command
    SCMDRReplicationAssignment copyPending = new SCMDRReplicationAssignment.Builder()
        .setContainerID(6L)
        .setAssignmentEpoch(12L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(600L)
        .setState(State.FALLBACK_COPY_PENDING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Arrays.asList(open, closed, promoting, promoted, copyPending));
    when(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .thenReturn(checkpoint(1L, 7L, target.getUuidString(), 60L,
            DRContainerReplicationReportProto.Status.STREAMING));

    SCMDRReplicationManager subject =
        newManagerWithAssignmentsReissue(config, null, sink, null,
            stateManager, null, SCMContext.emptyContext());
    DatanodeDetails replacementSource = sourceDn("dc1");
    setFallbackSources(subject, 6L, 600L, replacementSource);

    subject.reconcileAssignments(1_000L);

    // OPEN, CLOSED_CATCHING_UP
    assertThat(sink.startTargetReplicationCommands()).hasSize(2);

    // OPEN assignment command
    assertThat(sink.startTargetReplicationCommands()).anySatisfy(command -> {
      assertThat(command.getContainerID()).isEqualTo(1L);
    });
    // CLOSED_CATCHING_UP command
    assertThat(sink.startTargetReplicationCommands()).anySatisfy(command -> {
      assertThat(command.getContainerID()).isEqualTo(2L);
    });
    // PROMOTING durably records successful validation, so restart reissues
    // promotion directly.
    assertThat(sink.drPromoteCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(3L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(9L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(300L);
        });
    // FALLBACK_COPY_PENDING
    assertThat(sink.fullCopies()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(6L);
          assertThat(command.getSourceDatanodes()).isNotNull();
          assertThat(command.getSourceDatanodes()).singleElement().isEqualTo(replacementSource);
        });
  }

  @Test
  void automaticShadowSuppressesPersistedAssignmentReissue() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment open =
        new SCMDRReplicationAssignment.Builder()
            .setContainerID(1L)
            .setAssignmentEpoch(7L)
            .setSourceDns(Collections.singletonList(source))
            .setTargetDn(target)
            .setSourceDataCenter("dc1")
            .setTargetDataCenter("dc2")
            .setSourceBlockCommitSequenceId(100L)
            .setState(State.OPEN)
            .setPreviousState(State.OPEN)
            .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Collections.singletonList(open));
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(true);
    when(placementPolicy.isAutoShadowedMapping("dc1")).thenReturn(true);
    SCMDRReplicationManager subject =
        newManagerWithAssignmentsReissue(config, placementPolicy, sink, null,
            stateManager, null, SCMContext.emptyContext());

    subject.reconcileAssignments(1_000L);

    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void automaticShadowSuppressesPromotionAndFallbackRetries()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(30));
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment promoting = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.PROMOTING, 0L);
    SCMDRReplicationAssignment fallback = assignmentWithStateEnterTime(
        2L, 8L, source, target, State.FALLBACK_COPY_PENDING, 0L);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Arrays.asList(promoting, fallback));
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(true);
    when(placementPolicy.isAutoShadowedMapping("dc1")).thenReturn(true);
    SCMDRReplicationManager subject = newManager(config, placementPolicy, sink,
        null, stateManager, null, null, Clock.systemUTC(), false,
        nodeManagerFor(target), null);

    subject.reconcileAssignments(1_000L);

    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void automaticShadowSuppressesLiveFallbackReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.isAutoShadowedMapping("dc1")).thenReturn(true);
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L,
        Collections.singletonList(source), target, "dc1", "dc2", 100L,
        State.OPEN);
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 90L, 100L, 1_000L,
            Status.FALLBACK_REQUIRED, "DELTA_GAP"), 2_000L)).isTrue();

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.OPEN);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void fallbackReportDoesNotAlsoStartValidation() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject = newManager(config, null, sink);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L,
        Collections.singletonList(source), target, "dc1", "dc2", 100L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);
    setValidationSource(subject, 1L, source, 100L);

    setFallbackSources(subject, 1L, 100L, source);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 100L, 100L, 1_000L,
            Status.FALLBACK_REQUIRED, "DELTA_GAP"), 2_000L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.FALLBACK_COPY_PENDING);
    assertThat(sink.fullCopies()).hasSize(1);
    assertThat(sink.drValidationCommands()).isEmpty();
  }

  @Test
  void fallbackReportDoesNotStartValidationWhenTransitionFails()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRStateManager stateManager = spy(
        SCMDRStateManagerTestUtil.newInMemoryStateManager());
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext());
    SCMDRReplicationAssignment assignment = assignment(1L, 7L,
        Collections.singletonList(source), target, "dc1", "dc2", 100L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);
    setValidationSource(subject, 1L, source, 100L);
    doThrow(new IOException("ratis unavailable")).when(stateManager)
        .transitionAssignment(any(), eq(7L),
            eq(SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
                .FALLBACK_REQUIRED), any(), eq(100L));

    assertThat(subject.handleProgressReport(target,
        report(assignment, 100L, 100L, 1_000L,
            Status.FALLBACK_REQUIRED, "DELTA_GAP"), 2_000L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
    assertThat(sink.drValidationCommands()).isEmpty();
  }

  @Test
  void automaticShadowSuppressesLiveValidationReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.isAutoShadowedMapping("dc1")).thenReturn(true);
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L,
        Collections.singletonList(source), target, "dc1", "dc2", 100L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        validatedReport(assignment, source, 1_000L), 2_000L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void automaticShadowSuppressesSourceLifecycleTransition() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.isAutoShadowedMapping("dc1")).thenReturn(true);
    SCMDRReplicationManager subject =
        newManager(config, placementPolicy, sink);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L,
        Collections.singletonList(source), target, "dc1", "dc2", 100L,
        State.OPEN);
    recordAssignment(subject, assignment);

    subject.handleSourceContainerState(
        container(1L, HddsProtos.LifeCycleState.CLOSED));

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.OPEN);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void reissuesPersistedAssignmentsOrderByLifecyclePriorityThenAge() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment newerOpen = assignmentWithStateEnterTime(1L, 7L,
        source, target, SCMDRReplicationAssignment.State.OPEN, 300L);
    SCMDRReplicationAssignment olderOpen = assignmentWithStateEnterTime(2L, 8L,
        source, target, SCMDRReplicationAssignment.State.OPEN, 100L);
    SCMDRReplicationAssignment closed = assignmentWithStateEnterTime(3L, 9L,
        source, target, SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP,
        200L);
    SCMDRReplicationAssignment promoting = assignmentWithStateEnterTime(4L,
        10L, source, target, SCMDRReplicationAssignment.State.PROMOTING,
        400L);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments()).thenReturn(Arrays.asList(newerOpen,
        closed, olderOpen, promoting));
    SCMDRReplicationManager subject =
        newManagerWithAssignmentsReissue(config, null, sink, null,
            stateManager, null, SCMContext.emptyContext());

    subject.reconcileAssignments(1_000L);

    assertThat(sink.commands()).extracting(command -> {
      if (command instanceof DRPromoteTargetContainerCommand) {
        return ((DRPromoteTargetContainerCommand)command).getContainerID();
      }
      return ((DRStartTargetContainerReplicationCommand)command)
          .getContainerID();
    }).containsExactly(4L, 3L, 2L, 1L);
  }

  @Test
  void reissuesPersistedAssignmentsOnlyOncePerReadyPeriod() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment open = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments()).thenReturn(Collections.singletonList(open));
    SCMDRReplicationManager subject =
        newManagerWithAssignmentsReissue(config, null, sink, null,
            stateManager, null, SCMContext.emptyContext());

    subject.reconcileAssignments(1_000L);
    subject.reconcileAssignments(2_000L);

    assertThat(sink.startTargetReplicationCommands()).hasSize(1);
  }

  @Test
  void reissueRestoresTargetAllocation() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source,
        target, 100L, State.OPEN, 0).toBuilder()
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Collections.singletonList(assignment));
    SCMDRReplicationManager subject = newManager(config, null,
        new RecordingCommandSink(), null, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), true, nodeManager, null);

    subject.reconcileAssignments(1_000L);

    verify(nodeManager).recordAllocationForDatanode(targetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void leaderReadyRestoresTargetAllocationBeforeReissueDelay() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setWaitAfterSafeModeExit(Duration.ofSeconds(10));
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source,
        target, 100L, State.OPEN, 0).toBuilder()
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Collections.singletonList(assignment));
    SCMContext context = safeModeContext();
    AtomicLong now = new AtomicLong(1_000L);
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenAnswer(ignored -> now.get());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, context, clock, true, nodeManager, null);

    try {
      when(context.isInSafeMode()).thenReturn(false);
      subject.notifyStatusChanged();

      verify(nodeManager).recordAllocationForDatanode(targetInfo,
          ContainerID.valueOf(1L));
      assertThat(subject.shouldRun()).isFalse();
      assertThat(sink.commands()).isEmpty();

      when(context.isLeaderReady()).thenReturn(false);
      subject.notifyStatusChanged();
      GenericTestUtils.waitFor(() -> !subject.isRunning(), 10, 5_000);
      verify(nodeManager).removePendingAllocationForDatanode(targetInfo,
          ContainerID.valueOf(1L));

      now.set(2_000L);
      when(context.isLeaderReady()).thenReturn(true);
      subject.notifyStatusChanged();
      verify(nodeManager, times(2)).recordAllocationForDatanode(targetInfo,
          ContainerID.valueOf(1L));
      assertThat(subject.shouldRun()).isFalse();
      assertThat(sink.commands()).isEmpty();

      subject.stop();
      GenericTestUtils.waitFor(() -> !subject.isRunning(), 10, 5_000);
      now.set(12_000L);
      subject.reconcileAssignments(now.get());
      assertThat(sink.startTargetReplicationCommands()).hasSize(1);
      verify(nodeManager, times(2)).recordAllocationForDatanode(targetInfo,
          ContainerID.valueOf(1L));
    } finally {
      subject.stop();
    }
  }

  @ParameterizedTest
  @CsvSource({"7,false", "6,false", "7,true", "6,true"})
  void targetReportPreventsReservationReplayOnlyForCurrentEpoch(long reportEpoch, boolean reportBeforeReady)
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setWaitAfterSafeModeExit(Duration.ofSeconds(10));
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithPendingContainerTracker(target);
    DatanodeInfo targetInfo = nodeManager.getNode(target.getID());
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source, target, 100L, State.OPEN, 0)
        .toBuilder().build();
    stateManager.putAssignmentIfAbsent(assignment.toProtobuf());
    SCMContext context = safeModeContext();
    AtomicLong now = new AtomicLong(1_000L);
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenAnswer(ignored -> now.get());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, context, clock, true, nodeManager, null);

    try {
      if (reportBeforeReady) {
        subject.recordDrReplicaReport(target, drReplica(1L, 7L, ContainerReplicaProto.State.OPEN, reportEpoch));
      }
      when(context.isInSafeMode()).thenReturn(false);
      subject.notifyStatusChanged();
      subject.stop();
      GenericTestUtils.waitFor(() -> !subject.isRunning(), 10, 5_000);
      assertThat(subject.shouldRun()).isFalse();
      assertThat(sink.commands()).isEmpty();
      assertThat(nodeManager.hasAvailableSpace(targetInfo))
          .isEqualTo(reportBeforeReady && reportEpoch == 7L);

      if (!reportBeforeReady) {
        subject.recordDrReplicaReport(target, drReplica(1L, 7L, ContainerReplicaProto.State.OPEN, reportEpoch));
      }
      assertThat(nodeManager.hasAvailableSpace(targetInfo)).isEqualTo(reportEpoch == 7L);

      now.set(11_000L);
      subject.reconcileAssignments(now.get());

      assertThat(sink.startTargetReplicationCommands()).hasSize(1);
      assertThat(nodeManager.hasAvailableSpace(targetInfo)).isEqualTo(reportEpoch == 7L);
    } finally {
      subject.stop();
    }
  }

  @Test
  void missingTargetAllocationIsRetriedAfterReissue() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setWaitAfterSafeModeExit(Duration.ofSeconds(10));
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(null);
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source,
        target, 100L, State.OPEN, 0).toBuilder()
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Collections.singletonList(assignment));
    SCMContext context = safeModeContext();
    AtomicLong now = new AtomicLong(1_000L);
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenAnswer(ignored -> now.get());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, context, clock, true, nodeManager, null);

    try {
      when(context.isInSafeMode()).thenReturn(false);
      subject.notifyStatusChanged();
      verify(nodeManager, never()).recordAllocationForDatanode(any(), any());

      subject.stop();
      GenericTestUtils.waitFor(() -> !subject.isRunning(), 10, 5_000);
      now.set(11_000L);
      subject.reconcileAssignments(now.get());
      assertThat(sink.startTargetReplicationCommands()).hasSize(1);
      verify(nodeManager, never()).recordAllocationForDatanode(any(), any());

      when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
      subject.reconcileAssignments(now.get());

      verify(nodeManager).recordAllocationForDatanode(targetInfo,
          ContainerID.valueOf(1L));
      assertThat(sink.startTargetReplicationCommands()).hasSize(1);
    } finally {
      subject.stop();
    }
  }

  @Test
  void checkpointReplayRestoresTargetAllocationBeforeFallback() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 7L, source,
        target, 100L, State.OPEN, 0).toBuilder()
        .build();
    stateManager.putAssignmentIfAbsent(assignment.toProtobuf());
    stateManager.putProgressCheckpoint(checkpoint(1L, 7L,
        target.getUuidString(), 60L,
        DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED).toProtobuf());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManager, null);

    setFallbackSources(subject, 1L, 100L, source);

    subject.reconcileAssignments(1_000L);

    assertThat(sink.fullCopies()).hasSize(1);
    verify(nodeManager).recordAllocationForDatanode(targetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void reissueDoesNotDuplicateTargetAllocation() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(target), new RecordingCommandSink(), null, null,
        null, null, Clock.systemUTC(), false, nodeManager, null);
    assertThat(subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(target),
        20L, SCM_CONTAINER_SIZE)).isNotNull();
    subject.pauseAssignmentsReissue();
    subject.resumeAssignmentsReissue();

    subject.reconcileAssignments(1_000L);

    verify(nodeManager, times(1)).checkSpaceAndRecordAllocation(targetInfo,
        ContainerID.valueOf(1L));
    verify(nodeManager, never()).recordAllocationForDatanode(targetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void waitsAfterSafeModeExitBeforeReissuingPersistedAssignments() throws IOException {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setWaitAfterSafeModeExit(Duration.ofSeconds(10));
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment open = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments()).thenReturn(Collections.singletonList(open));
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenReturn(1_000L, 5_000L, 11_000L);
    SCMDRReplicationManager subject =
        newManagerWithAssignmentsReissue(config, null, sink, null,
            stateManager, null, SCMContext.emptyContext(), clock);

    subject.reconcileAssignments(5000L);
    assertThat(sink.commands()).isEmpty();

    subject.reconcileAssignments(11_000L);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getContainerID()).isEqualTo(1L));
  }

  @ParameterizedTest
  @CsvSource({"OPEN,0", "CLOSED,1"})
  void reconciliationChecksAbandonOnceWithoutCommands(LifeCycleState containerState, int replicaReads)
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 8L, source, target, State.OPEN, 100L);
    recordAssignmentInStateManager(stateManager, assignment);
    ContainerInfo container = container(1L, containerState);
    ContainerManager containerManager = containerManagerFor(container, replica(source));
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target), containerManager);

    subject.reconcileAssignments(2_000L);

    assertThat(subject.getAssignment(1L)).isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
    verify(containerManager).getContainer(container.containerID());
    verify(containerManager, times(replicaReads)).getContainerReplicas(container.containerID());
  }

  @ParameterizedTest
  @CsvSource({"OPEN,0", "CLOSED,2", "DELETED,0"})
  void containerReportAbandonChecksReuseSuppliedContainer(LifeCycleState containerState, int replicaReads)
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(
        1L, 8L, source, target, 7L, State.CLOSED_CATCHING_UP, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    ContainerInfo container = container(1L, containerState);
    ContainerManager containerManager = containerManagerFor(container, replica(source));
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target), containerManager);

    assertThat(subject.handleContainerReplicaReport(source, container,
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 0L))).isFalse();
    subject.handleSourceContainerState(container);

    assertThat(subject.getAssignment(1L)).isEqualTo(assignment);
    assertThat(sink.commands()).isEmpty();
    verify(containerManager, never()).getContainer(any());
    verify(containerManager, times(replicaReads)).getContainerReplicas(container.containerID());
  }

  @Test
  void retriesPromotingAssignmentsPeriodically() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(30));
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Collections.singletonList(assignment));
    NodeManager nodeManager = nodeManagerFor(target);

    SCMDRReplicationManager subject =
        newManager(config, null, sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);

    subject.reconcileAssignments(1000L);
    subject.reconcileAssignments(29_000L);
    subject.reconcileAssignments(31_000L);

    assertThat(sink.drPromoteCommands()).hasSize(2);
    assertThat(sink.drPromoteCommands()).allSatisfy(command -> {
      assertThat(command.getContainerID()).isEqualTo(1L);
      assertThat(command.getAssignmentEpoch()).isEqualTo(7L);
      assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(100L);
    });
  }

  @Test
  void drReplicaTargetReportDoesNotResetPromotionRetryTimer() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(30));
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationManager subject = newManager(config, null, sink, null, null,
        null, null, Clock.systemUTC(), false, nodeManagerFor(target), null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    subject.reconcileAssignments(1_000L);
    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 100L, ContainerReplicaProto.State.CLOSED, 7L)))
        .isTrue();
    subject.reconcileAssignments(2_000L);
    subject.reconcileAssignments(31_000L);

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(sink.drPromoteCommands()).hasSize(2);
  }

  @Test
  void retriesOnlyPromotingAssignments() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment promoting = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    SCMDRReplicationAssignment closed = new SCMDRReplicationAssignment.Builder()
        .setContainerID(2L)
        .setAssignmentEpoch(8L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(200L)
        .setState(State.CLOSED_CATCHING_UP)
        .setPreviousState(State.OPEN)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Arrays.asList(promoting, closed));

    SCMDRReplicationManager subject = newRunningManagerWithoutReissue(config,
        null, sink, null, stateManager, null);
    setValidationSource(subject, 1L, source, 100L);
    subject.reconcileAssignments(1000L);

    assertThat(sink.drValidationCommands()).isEmpty();
    assertThat(sink.drPromoteCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(7L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(100L);
        });
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
  }

  @Test
  void doesNotSendPromotionCommandWhenPromotingStateCannotBePersisted()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(assignment);
    when(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .thenReturn(checkpoint(1L, 7L, target.getUuidString(), 100L,
            DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED));
    when(stateManager.transitionAssignment(any(), eq(7L),
        eq(SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
            .START_PROMOTION), any(), eq(0L)))
        .thenThrow(new IOException("ratis unavailable"));
    SCMDRReplicationManager subject =
        newManager(config, null, sink, null,
            stateManager, null, SCMContext.emptyContext());

    subject.handleSourceContainerState(container(1L,
        HddsProtos.LifeCycleState.CLOSED));

    assertThat(sink.drPromoteCommands()).isEmpty();
  }

  @Test
  void reconcileRetriesPromotionAndCleansUpExpiredPromotedAssignments()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setReconciliationInterval(Duration.ofSeconds(30));
    config.setPromotedAssignmentRetention(Duration.ofMinutes(5));
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment promoting = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    SCMDRReplicationAssignment promoted = new SCMDRReplicationAssignment.Builder()
        .setContainerID(2L)
        .setAssignmentEpoch(8L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(200L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    when(stateManager.getAssignments())
        .thenReturn(Arrays.asList(promoting, promoted));

    SCMDRReplicationManager subject =
        newManager(config, null, sink, null,
            stateManager, null, SCMContext.emptyContext());

    subject.reconcileAssignments(1000L + Duration.ofMinutes(5).toMillis());

    assertThat(sink.drPromoteCommands()).singleElement()
        .satisfies(command -> assertThat(command.getContainerID())
            .isEqualTo(1L));
    verify(stateManager).deleteState(
        HddsProtos.ContainerID.newBuilder().setId(2L).build(), 8L);
  }

  @Test
  void closedContainerPromotesOnlyAfterTargetCatchesFinalBcsid() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(5L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    setValidationSource(subject, 1L, source, 7L);

    // Close the source container to trigger CLOSED_CATCHING_UP
    subject.handleSourceContainerState(container(1L,
        HddsProtos.LifeCycleState.CLOSED));
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);

    // Target has not caught up yet (source BCSID is 7, but target BCSID is 6)
    assertThat(subject.handleProgressReport(target,
        report(assignment, 6L, 7L, 1000L), 1100L)).isTrue();
    // This should not trigger promotion since the target BCSID is still below
    // the source BCSID.
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);

    // Target now caught up (source BCSID and target BCSID is 7)
    assertThat(subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L), 1200L)).isTrue();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(sink.drValidationCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(1L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(7L);
          assertThat(command.getSource()).isEqualTo(source);
        });

    assertThat(subject.handleProgressReport(target,
        validatedReport(subject.getAssignment(1L), source, 1300L),
        1400L))
        .isTrue();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(sink.drPromoteCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(1L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(7L);
        });

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
  }

  @Test
  void validatedReportFromUnassignedSourceDoesNotPromote() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    DRContainerReplicationReportProto report =
        validatedReport(assignment, source, 1000L)
            .toBuilder()
            .setActiveSourceUuid(sourceDn("dc1").getUuidString())
            .build();

    assertThat(subject.handleProgressReport(target, report, 1100L)).isTrue();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.drPromoteCommands()).isEmpty();
  }

  @Test
  void validatedReportWithoutChecksumPromotes() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);
    DRContainerReplicationReportProto report =
        report(assignment, 7L, 7L, 1000L, Status.CHECKSUM_VALIDATED, "")
            .toBuilder()
            .setActiveSourceUuid(source.getUuidString())
            .build();

    assertThat(subject.handleProgressReport(target, report, 1100L)).isTrue();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.PROMOTING);
    assertThat(sink.drPromoteCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(1L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(7L);
        });
  }

  @Test
  void validatedReportDoesNotPromoteWhenManagerShouldNotRun() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        null, null, safeModeContext());
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    assertThat(subject.isEnabled()).isTrue();
    assertThat(subject.shouldRun()).isFalse();
    assertThat(subject.handleProgressReport(target,
        validatedReport(assignment, source, 1000L), 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.drPromoteCommands()).isEmpty();
  }

  @Test
  void checksumMismatchDoesNotScheduleFallbackWhenManagerShouldNotRun() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        null, null, safeModeContext());
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    assertThat(subject.isEnabled()).isTrue();
    assertThat(subject.shouldRun()).isFalse();
    assertThat(subject.handleProgressReport(target,
        checksumMismatchReport(assignment, source, 1000L), 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
  }

  @Test
  void checksumMismatchSchedulesFallbackWhenManagerShouldRun() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    setFallbackSources(subject, 1L, 7L, source);

    assertThat(subject.handleProgressReport(target,
        checksumMismatchReport(assignment, source, 1000L), 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.FALLBACK_COPY_PENDING);
    assertThat(sink.fullCopies()).hasSize(1);
  }

  @Test
  void checksumMismatchAfterValidationDoesNotReversePromotion() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.PROMOTING);
    recordAssignment(subject, assignment);
    assertThat(subject.handleProgressReport(target,
        checksumMismatchReport(assignment, source, 1000L),
        1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.PROMOTING);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
  }

  @Test
  void checksumMismatchWithoutValidationDetailsDoesNotScheduleFallback() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.PROMOTING);
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L, Status.CHECKSUM_MISMATCH, ""),
        1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.PROMOTING);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
  }

  @Test
  void checksumMismatchFromDifferentActiveSourceDoesNotScheduleFallback() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails otherSource = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Arrays.asList(source, otherSource), target, "dc1", "dc2", 7L,
        State.PROMOTING);
    recordAssignment(subject, assignment);
    DRContainerReplicationReportProto report =
        checksumMismatchReport(assignment, source, 1000L).toBuilder()
            .setActiveSourceUuid(otherSource.getUuidString())
            .build();

    assertThat(subject.handleProgressReport(target, report, 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.PROMOTING);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
  }

  @Test
  void checksumMismatchForDifferentFinalBcsidDoesNotScheduleFallback() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.PROMOTING);
    recordAssignment(subject, assignment);
    DRContainerReplicationReportProto report =
        checksumMismatchReport(assignment, source, 1000L).toBuilder()
            .setSourceBlockCommitSequenceId(8L)
            .build();

    assertThat(subject.handleProgressReport(target, report, 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.PROMOTING);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
  }

  @Test
  void validationReportFromEarlierRetryPromotes() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(
        container(1L, HddsProtos.LifeCycleState.CLOSED), replica(source));
    SCMDRReplicationManager subject = newManager(config, null, sink,
        nodeManagerWithSpace(), containerManager);
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L), 1100L);
    subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1200L), 1300L);
    assertThat(sink.drValidationCommands()).hasSize(2);

    assertThat(subject.handleProgressReport(target,
        validatedReport(assignment, source, 1400L), 1500L)).isTrue();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.PROMOTING);
    assertThat(sink.drPromoteCommands()).hasSize(1);
  }

  @Test
  void validationReportFromEarlierAssignmentDoesNotPromote() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment current = assignment(1L, 2L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    SCMDRReplicationAssignment previous = assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, current);

    assertThat(subject.handleProgressReport(target,
        validatedReport(previous, source, 1000L),
        1100L)).isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.drPromoteCommands()).isEmpty();
  }

  @Test
  void validationSelectsClosedSourceAtFinalBcsid() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails staleSource = sourceDn("dc1");
    DatanodeDetails closedSource = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        replica(staleSource, ContainerReplicaProto.State.CLOSED, 6L),
        replica(closedSource, ContainerReplicaProto.State.CLOSED, 7L));
    SCMDRReplicationManager subject = newManager(config, null, sink,
        nodeManagerWithSpace(), containerManager);
    SCMDRReplicationAssignment assignment = assignment(1L, 1L,
        Arrays.asList(staleSource, closedSource), target, "dc1", "dc2", 7L,
        State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L), 1100L);

    assertThat(sink.drValidationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getSource())
            .isEqualTo(closedSource));
  }

  @Test
  void drReplicaIsHiddenFromNormalPlacementEvenAfterPromotion() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerInfo openContainer =
        container(1L, HddsProtos.LifeCycleState.OPEN);
    ContainerReplicaProto drReplica = drReplica(1L, 6L,
        ContainerReplicaProto.State.OPEN);

    subject.recordDrReplicaReport(target, drReplica);

    assertThat(subject.handleContainerReplicaReport(target,
        openContainer, drReplica)).isTrue();
    assertThat(getDrReplicaReport(subject, 1L).getDatanode())
        .isEqualTo(target);
    assertThat(getDrReplicaReport(subject, 1L)
        .getDurableBlockCommitSequenceId()).isEqualTo(6L);

    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(3L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 6L, ContainerReplicaProto.State.CLOSED)))
        .isTrue();
  }

  @Test
  void drReplicaTargetReportDoesNotAdvanceSourceContainerState() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, 1L,
        Collections.singletonList(source), target, "dc1", "dc2", 7L,
        SCMDRReplicationAssignment.State.OPEN));

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(getDrReplicaReport(subject, 1L)).isNotNull();
  }

  @Test
  void deletedDrReplicaReportRemovesVolatileReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails target = targetDn("dc2");

    subject.recordDrReplicaReport(target,
        drReplica(1L, 6L, ContainerReplicaProto.State.OPEN));
    assertThat(getDrReplicaReport(subject, 1L)).isNotNull();

    subject.recordDrReplicaReport(target,
        drReplica(1L, 6L, ContainerReplicaProto.State.DELETED));

    assertThat(getDrReplicaReport(subject, 1L)).isNull();
  }

  @Test
  void activeDrReplicaDatanodesAreHiddenWhenDrIsDisabled() {
    SCMDRReplicationManager subject = newManager(config());
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);

    assertThat(subject.getActiveDrReplicaDatanodes(1L)).isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesFallbackToAssignment() throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);

    assertThat(subject.getActiveDrReplicaDatanodes(1L)).containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesUseOldProgressWithStaleContainerReport() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    long now = System.currentTimeMillis();
    assertThat(subject.handleProgressReport(target,
        withReportTime(report(assignment, 6L, 6L, 1L), 1L),
        now)).isTrue();

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesUseCaughtUpProgress() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    long now = System.currentTimeMillis();

    assertThat(subject.handleProgressReport(target,
        withReportTime(report(assignment, 6L, 6L, now - 1L), now),
        now)).isTrue();

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesUseLaggingProgress() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    long now = System.currentTimeMillis();

    assertThat(subject.handleProgressReport(target,
        withReportTime(report(assignment, 5L, 6L, now - 1L), now),
        now)).isTrue();

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesReturnProgressAndAssignmentTargetsInOrder() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails previousTarget = targetDn("dc2");
    DatanodeDetails currentTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(
        previousTarget, NodeStatus.inServiceHealthy(), currentTarget,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment previousAssignment = assignmentWithStateEnterTime(
        1L, 7L, source, previousTarget, State.OPEN, 1000L);
    SCMDRReplicationAssignment currentAssignment = assignmentWithStateEnterTime(
        1L, 8L, source, currentTarget, State.OPEN, 2000L);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(currentAssignment);
    when(stateManager.getProgress(ContainerID.valueOf(1L))).thenReturn(
        SCMDRProgressState.fromReport(report(previousAssignment, 5L, 6L,
            1000L), 0L));

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(previousTarget, currentTarget);
  }

  @Test
  void activeDrReplicaDatanodesReturnCheckpointAndAssignmentTargetsInOrder() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails previousTarget = targetDn("dc2");
    DatanodeDetails currentTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(
        previousTarget, NodeStatus.inServiceHealthy(), currentTarget,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment currentAssignment = assignmentWithStateEnterTime(
        1L, 8L, source, currentTarget, State.OPEN, 2000L);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(currentAssignment);
    when(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .thenReturn(checkpoint(1L, 7L, previousTarget.getUuidString(), 5L,
            DRContainerReplicationReportProto.Status.STREAMING));

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(previousTarget, currentTarget);
  }

  @Test
  void activeDrReplicaDatanodesReturnAllEvidenceTargetsInOrder() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails progressTarget = targetDn("dc2");
    DatanodeDetails checkpointTarget = targetDn("dc2");
    DatanodeDetails assignmentTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(progressTarget,
        NodeStatus.inServiceHealthy(), checkpointTarget,
        NodeStatus.inServiceHealthy(), assignmentTarget,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment progressAssignment = assignmentWithStateEnterTime(
        1L, 7L, source, progressTarget, State.OPEN, 1000L);
    SCMDRReplicationAssignment currentAssignment = assignmentWithStateEnterTime(
        1L, 9L, source, assignmentTarget, State.OPEN, 3000L);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(currentAssignment);
    when(stateManager.getProgress(ContainerID.valueOf(1L))).thenReturn(
        SCMDRProgressState.fromReport(report(progressAssignment, 5L, 6L,
            1000L), 0L));
    when(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .thenReturn(checkpoint(1L, 8L, checkpointTarget.getUuidString(), 5L,
            DRContainerReplicationReportProto.Status.STREAMING));

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(progressTarget, checkpointTarget, assignmentTarget);
  }

  @Test
  void activeDrReplicaDatanodesExcludeReassignmentRequiredProgressTarget() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    stateManager.putProgress(SCMDRProgressState.fromReport(
        withReportTime(report(assignment, 0L, 6L, 1000L,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED,
            "TARGET_CONTAINER_EXISTS"), 1000L), 0L));

    assertThat(subject.getActiveDrReplicaDatanodes(1L)).isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesExcludeReassignmentRequiredCheckpoint()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    stateManager.putProgressCheckpoint(SCMDRProgressCheckpoint.fromProgress(
        SCMDRProgressState.fromReport(withReportTime(report(assignment, 0L,
            6L, 1000L,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED,
            "TARGET_CONTAINER_EXISTS"), 1000L), 0L), 1000L, 1000L)
        .toProtobuf());

    assertThat(subject.getActiveDrReplicaDatanodes(1L)).isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesKeepNoCleanTargetCheckpointVisible()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    stateManager.putProgressCheckpoint(SCMDRProgressCheckpoint.fromProgress(
        SCMDRProgressState.fromReport(withReportTime(report(assignment, 5L,
            6L, 1000L,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED,
            "REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET"), 1000L), 0L), 1000L,
        1000L).toProtobuf());

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesKeepMaxAttemptsCheckpointVisible()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    stateManager.putProgressCheckpoint(SCMDRProgressCheckpoint.fromProgress(
        SCMDRProgressState.fromReport(withReportTime(report(assignment, 5L,
            6L, 1000L,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED,
            "REASSIGNMENT_BLOCKED_MAX_ATTEMPTS"), 1000L), 0L), 1000L,
        1000L).toProtobuf());

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesKeepFailedProgressVisible() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        withReportTime(report(assignment, 5L, 6L, 1000L,
            DRContainerReplicationReportProto.Status.FAILED,
            "DELTA_GAP"), 1000L),
        1000L)).isTrue();

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesSkipDeadCandidateAndKeepNextCandidate() {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails previousTarget = targetDn("dc2");
    DatanodeDetails currentTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(previousTarget,
        NodeStatus.inServiceDead(), currentTarget, NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment previousAssignment = assignmentWithStateEnterTime(
        1L, 7L, source, previousTarget, State.OPEN, 1000L);
    SCMDRReplicationAssignment currentAssignment = assignmentWithStateEnterTime(
        1L, 8L, source, currentTarget, State.OPEN, 2000L);
    when(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .thenReturn(currentAssignment);
    when(stateManager.getProgress(ContainerID.valueOf(1L))).thenReturn(
        SCMDRProgressState.fromReport(report(previousAssignment, 5L, 6L,
            1000L), 0L));

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(currentTarget);
  }

  @Test
  void activeDrReplicaDatanodesUseCheckpointWithoutProgress()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    stateManager.putProgressCheckpoint(checkpoint(1L, 7L,
        target.getUuidString(), 5L,
        DRContainerReplicationReportProto.Status.STREAMING).toProtobuf());

    assertThat(getProgress(subject, 1L)).isNull();
    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .containsExactly(target);
  }

  @Test
  void activeDrReplicaDatanodesExcludeFallbackWithZeroDurableBcsid()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    long now = System.currentTimeMillis();

    assertThat(subject.handleProgressReport(target,
        withReportTime(report(assignment, 0L, 6L, now - 1L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), now), now)).isTrue();

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesUseFallbackCopyPendingWithProgress()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.FALLBACK_COPY_PENDING, 1000L);
    recordAssignment(subject, assignment);
    long now = System.currentTimeMillis();
    stateManager.putProgress(SCMDRProgressState.fromReport(
        withReportTime(report(assignment, 0L, 6L, now - 1L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), now), 0L));

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesUseFallbackCopyPendingWithCheckpoint()
      throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), null, stateManager, null, null,
        Clock.systemUTC(), false, nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.FALLBACK_COPY_PENDING, 1000L);
    recordAssignment(subject, assignment);
    stateManager.putProgressCheckpoint(SCMDRProgressCheckpoint.fromProgress(
        SCMDRProgressState.fromReport(withReportTime(report(assignment, 0L,
            6L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 1000L), 0L), 1000L, 1000L)
        .toProtobuf());

    assertThat(subject.getActiveDrReplicaDatanodes(1L))
        .isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesIgnorePromotedReport() throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceHealthy());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.PROMOTED, 1000L);
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 6L, ContainerReplicaProto.State.CLOSED, 7L));

    assertThat(subject.getActiveDrReplicaDatanodes(1L)).isEmpty();
  }

  @Test
  void activeDrReplicaDatanodesIgnoreDeadNodes() throws Exception {
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerForReadVisibility(target,
        NodeStatus.inServiceDead());
    SCMDRReplicationManager subject = newManager(readVisibilityConfig(), null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 1000L);
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 6L, ContainerReplicaProto.State.OPEN, 7L));

    assertThat(subject.getActiveDrReplicaDatanodes(1L)).isEmpty();
  }

  @Test
  void deletedDrReplicaContainerReportRemovesVolatileReportOnly() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L));
    assertThat(getDrReplicaReport(subject, 1L)).isNotNull();

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.DELETED, 1L)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L)).isNull();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void deletedNormalContainerReportDoesNotRunPromotedLogic() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.DELETED, 1L)))
        .isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void deletedDrReplicaTargetReportDoesNotLeaveActiveReportAfterFallbackAdvances() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.FALLBACK_COPY_PENDING)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 3L, ContainerReplicaProto.State.OPEN));

    subject.handleTargetReplicaCleanupComplete(target, 1L, 0L, 1200L);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 3L, ContainerReplicaProto.State.DELETED));

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.commands()).isEmpty();
    assertThat(getDrReplicaReport(subject, 1L)).isNull();
  }

  @Test
  void drReplicaDiagnosticsClassifyStaleReports() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails activeTarget = targetDn("dc2");
    DatanodeDetails staleTarget = targetDn("dc2");
    DatanodeDetails openTarget = targetDn("dc2");
    SCMDRReplicationAssignment promoted = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(11L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(activeTarget)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    recordAssignment(subject, promoted);
    recordAssignment(subject, assignment(3L, source, openTarget, State.OPEN));

    subject.recordDrReplicaReport(activeTarget,
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED));
    subject.recordDrReplicaReport(staleTarget,
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED));
    subject.recordDrReplicaReport(staleTarget,
        drReplica(2L, 4L, ContainerReplicaProto.State.OPEN));
    subject.recordDrReplicaReport(openTarget,
        drReplica(3L, 0L, ContainerReplicaProto.State.OPEN));

    assertThat(getDrReplicaReports(subject)).hasSize(4);
    assertThat(getStaleDrReplicaReports(subject)).hasSize(2);
    assertThat(getStaleDrReplicaReports(subject)).extracting(
        SCMDRReplicationManager.DRReplicaReport::getDiagnostic)
        .containsExactlyInAnyOrder(
            SCMDRReplicationManager.DRReplicaDiagnostic.STALE_NON_TARGET,
            SCMDRReplicationManager.DRReplicaDiagnostic.STALE_NO_ASSIGNMENT);
    SCMDRReport report = getReport(subject, 10, 1_000L);
    assertThat(report.getProtectedOpenContainerCount()).isOne();
    assertThat(report.getStaleDrReplicaCount()).isEqualTo(2);
  }

  @Test
  void oldEpochDrReplicaReportSchedulesStaleCleanup() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(oldTarget);
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), false, nodeManager,
        testContainerManager());
    recordAssignment(subject, assignment(1L, 9L, source, newTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleContainerReplicaReport(oldTarget,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 8L)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic
            .STALE_OLD_ASSIGNMENT);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> {
          assertThat(cleanup.getStaleDatanode()).isEqualTo(oldTarget);
          assertThat(cleanup.getStaleAssignmentEpoch()).isEqualTo(8L);
          assertThat(cleanup.getSupersedingAssignmentEpoch()).isEqualTo(9L);
          assertThat(cleanup.getReason()).isEqualTo(
              SCMDRStaleReplicaCleanup.Reason.STALE_REPLICA_REPORT);
        });
    assertThat(sink.targetCleanupDatanodes()).containsExactly(oldTarget);
    assertThat(sink.targetCleanupCommands()).singleElement()
        .satisfies(command -> assertThat(command.getAssignmentEpoch())
            .isEqualTo(8L));
  }

  @Test
  void nonTargetDrReplicaReportSchedulesStaleCleanup() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails activeTarget = targetDn("dc2");
    DatanodeDetails staleTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(staleTarget);
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(),
        false, nodeManager, testContainerManager());
    recordAssignment(subject, assignment(1L, 9L, source, activeTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleContainerReplicaReport(staleTarget,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 9L)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic
            .STALE_NON_TARGET);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> {
          assertThat(cleanup.getStaleDatanode()).isEqualTo(staleTarget);
          assertThat(cleanup.getStaleAssignmentEpoch()).isEqualTo(9L);
          assertThat(cleanup.getSupersedingAssignmentEpoch()).isEqualTo(9L);
        });
    assertThat(sink.targetCleanupDatanodes()).containsExactly(staleTarget);
  }

  @Test
  void noAssignmentDrReplicaReportSchedulesStaleCleanup() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails staleTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(staleTarget);
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(),
        false, nodeManager, testContainerManager());

    assertThat(subject.handleContainerReplicaReport(staleTarget,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 8L)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic
            .STALE_NO_ASSIGNMENT);
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> {
          assertThat(cleanup.getStaleDatanode()).isEqualTo(staleTarget);
          assertThat(cleanup.getStaleAssignmentEpoch()).isEqualTo(8L);
          assertThat(cleanup.getSupersedingAssignmentEpoch()).isEqualTo(8L);
        });
    assertThat(sink.targetCleanupDatanodes()).containsExactly(staleTarget);
  }

  @Test
  void promotedDrReplicaReportDoesNotScheduleStaleCleanup() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject =
        newManager(config, null, sink, null, stateManager, null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        State.PROMOTED, 0));

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 8L)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic.PROMOTED);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.targetCleanupCommands()).isEmpty();
  }

  @Test
  void activeDrReplicaReportDoesNotScheduleStaleCleanup() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject =
        newManager(config, null, sink, null, stateManager, null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 8L)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.targetCleanupCommands()).isEmpty();
  }

  @Test
  void activeDrReplicaReportReleasesTargetAllocation() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeInfo targetInfo = mock(DatanodeInfo.class);
    NodeManager nodeManager = nodeManagerWithSpace();
    when(targetInfo.getID()).thenReturn(target.getID());
    when(nodeManager.getNode(target.getID())).thenReturn(targetInfo);
    SCMDRReplicationManager subject = newManager(config, null,
        new RecordingCommandSink(), null, null, null, null,
        Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0).toBuilder()
        .build());
    subject.pauseAssignmentsReissue();
    subject.resumeAssignmentsReissue();
    subject.reconcileAssignments(1_000L);
    verify(nodeManager).recordAllocationForDatanode(targetInfo, ContainerID.valueOf(1L));

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.OPEN, 8L)))
        .isTrue();

    verify(nodeManager).removePendingAllocationForDatanode(targetInfo,
        ContainerID.valueOf(1L));
  }

  @Test
  void targetReportDoesNotReleaseUntrackedAllocation() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithPendingContainerTracker(target);
    DatanodeInfo targetInfo = nodeManager.getNode(target.getID());
    SCMDRReplicationManager subject = newManager(config, null, new RecordingCommandSink(), null,
        null, null, null, Clock.systemUTC(), false, nodeManager, null);
    recordAssignment(subject, assignment(1L, 8L, source, target, 12L, State.OPEN, 0));
    nodeManager.recordAllocationForDatanode(targetInfo, ContainerID.valueOf(1L));

    subject.recordDrReplicaReport(target, drReplica(1L, 7L, ContainerReplicaProto.State.OPEN, 8L));

    assertThat(nodeManager.hasAvailableSpace(targetInfo)).isFalse();
  }

  @Test
  void delayedTargetReportDoesNotReleaseNewEpochAllocation() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithPendingContainerTracker(target);
    DatanodeInfo targetInfo = nodeManager.getNode(target.getID());
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    AtomicLong epochs = new AtomicLong();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), new RecordingCommandSink(), null,
        stateManager, epochs::incrementAndGet, null, Clock.systemUTC(), false, nodeManager, null);
    SCMDRReplicationAssignment original = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(target), 12L, SCM_CONTAINER_SIZE);
    assertThat(original).isNotNull();
    CountDownLatch assignmentRead = new CountDownLatch(1);
    CountDownLatch releaseReport = new CountDownLatch(1);
    AtomicLong reads = new AtomicLong();
    doAnswer(invocation -> {
      Object result = invocation.callRealMethod();
      if (reads.getAndIncrement() == 0) {
        assignmentRead.countDown();
        assertThat(releaseReport.await(5, TimeUnit.SECONDS)).isTrue();
      }
      return result;
    }).when(stateManager).getAssignment(ContainerID.valueOf(1L));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      ContainerReplicaProto report = drReplica(1L, 7L, ContainerReplicaProto.State.OPEN, original.getAssignmentEpoch());
      Future<?> delayedReport = executor.submit(() -> subject.recordDrReplicaReport(target, report));
      assertThat(assignmentRead.await(5, TimeUnit.SECONDS)).isTrue();
      subject.recordDrReplicaReport(target, report);
      assertThat(nodeManager.hasAvailableSpace(targetInfo)).isTrue();
      assertThat(stateManager.deleteState(HddsProtos.ContainerID.newBuilder().setId(1L).build(),
          original.getAssignmentEpoch())).isTrue();
      SCMDRReplicationAssignment replacement = subject.allocateOpenContainerAssignment(1L,
          Collections.singletonList(source), Collections.singletonList(target), 12L, SCM_CONTAINER_SIZE);
      assertThat(replacement).isNotNull();
      assertThat(replacement.getAssignmentEpoch()).isGreaterThan(original.getAssignmentEpoch());
      assertThat(nodeManager.hasAvailableSpace(targetInfo)).isFalse();

      releaseReport.countDown();
      delayedReport.get(5, TimeUnit.SECONDS);

      assertThat(subject.getAssignment(1L)).isEqualTo(replacement);
      assertThat(nodeManager.hasAvailableSpace(targetInfo)).isFalse();
    } finally {
      releaseReport.countDown();
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void missingEpochDrReplicaReportDoesNotScheduleStaleCleanup() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject =
        newManager(config, null, sink, null, stateManager, null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails activeTarget = targetDn("dc2");
    DatanodeDetails staleTarget = targetDn("dc2");
    recordAssignment(subject, assignment(1L, 8L, source, activeTarget, 12L,
        SCMDRReplicationAssignment.State.OPEN, 0));

    assertThat(subject.handleContainerReplicaReport(staleTarget,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED)))
        .isTrue();

    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic
            .STALE_NON_TARGET);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.targetCleanupCommands()).isEmpty();
  }

  @Test
  void promotingAssignmentPromotesOnlyAfterNormalClosedTargetReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails otherTarget = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(otherTarget,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 6L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
  }

  @Test
  void promotingAssignmentDoesNotPromoteFromDrReplicaTargetReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED)))
        .isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
  }

  @Test
  void drReplicaReportWithOldEpochDoesNotPromoteCurrentAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(2L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(getDrReplicaReport(subject, 1L).getDiagnostic())
        .isEqualTo(SCMDRReplicationManager.DRReplicaDiagnostic
            .STALE_OLD_ASSIGNMENT);
  }

  @Test
  void normalReplicaWithoutDrEpochDoesNotPromoteCurrentAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(2L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED)))
        .isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
  }

  @Test
  void closedSourceStartsPromotionAndWaitsForTargetReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    setValidationSource(subject, 1L, source, 7L);
    assertThat(subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L), 1100L)).isTrue();

    ContainerReplicaProto openReplica = drReplica(1L, 7L,
        ContainerReplicaProto.State.OPEN);
    assertThat(subject.handleContainerReplicaReport(
        target, container(1L, HddsProtos.LifeCycleState.CLOSED), openReplica))
        .isTrue();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);

    subject.handleSourceContainerState(
        container(1L, HddsProtos.LifeCycleState.CLOSED));

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(sink.drValidationCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(1L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(7L);
        });
    assertThat(sink.closeCommands()).isEmpty();
  }

  @Test
  void quasiClosedSourceDoesNotStartPromotion() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    assertThat(subject.handleProgressReport(target,
        report(assignment, 7L, 7L, 1000L), 1100L)).isTrue();

    subject.handleSourceContainerState(container(1L,
        HddsProtos.LifeCycleState.QUASI_CLOSED));

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(sink.drPromoteCommands()).isEmpty();
  }

  @Test
  void drReplicaClosedCaughtUpTargetReportDoesNotPromote() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
  }

  @Test
  void normalClosedCaughtUpTargetReportPromotesAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L)))
        .isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
  }

  @Test
  void activeAssignmentProtectsSourceAndTargetDataCenterReplicas() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source1 = sourceDn("dc1");
    DatanodeDetails source2 = sourceDn("dc1");
    DatanodeDetails source3 = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails otherTargetDc = targetDn("dc2");
    DatanodeDetails unrelated = sourceDn("dc1");
    NodeManager nodeManager = nodeManagerWithTopology(source1, source2,
        source3, target, otherTargetDc, unrelated);
    SCMDRReplicationManager subject = newManager(config, null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Arrays.asList(source1, source2, source3))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), source1, true))
        .isFalse();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), source2, true))
        .isFalse();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), target, true))
        .isFalse();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), otherTargetDc, true))
        .isFalse();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), unrelated, true))
        .isTrue();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), unrelated, false))
        .isFalse();
  }

  @Test
  void disabledDrDoesNotVetoReplicaDeletion() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(false);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), source, true)).isTrue();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), target, false)).isFalse();
  }

  @Test
  void promotedLocalDeleteUsesNormalPlacementDecision() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), source, false))
        .isFalse();
    assertThat(subject.canDeleteReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), target, true))
        .isTrue();
  }

  @Test
  void activeAssignmentProtectsSourceAndTargetDataCenterFromMove() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source1 = sourceDn("dc1");
    DatanodeDetails source2 = sourceDn("dc1");
    DatanodeDetails source3 = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails otherTargetDc = targetDn("dc2");
    DatanodeDetails unrelatedSourceDc = sourceDn("dc1");
    DatanodeDetails allowedTarget = sourceDn("dc1");
    NodeManager nodeManager = nodeManagerWithTopology(source1, source2,
        source3, target, otherTargetDc, unrelatedSourceDc, allowedTarget);
    SCMDRReplicationManager subject = newManager(config, null,
        new RecordingCommandSink(), nodeManager, testContainerManager());
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Arrays.asList(source1, source2, source3))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    ContainerInfo container = container(1L, HddsProtos.LifeCycleState.CLOSED);
    assertThat(subject.canMoveReplica(container, source1, allowedTarget))
        .isFalse();
    assertThat(subject.canMoveReplica(container, otherTargetDc, allowedTarget))
        .isFalse();
    assertThat(subject.canMoveReplica(container, unrelatedSourceDc,
        otherTargetDc)).isFalse();
    assertThat(subject.canMoveReplica(container, unrelatedSourceDc,
        allowedTarget)).isTrue();
  }

  @Test
  void promotedMoveUsesNormalBalancerDecision() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.canMoveReplica(container(1L,
        HddsProtos.LifeCycleState.CLOSED), source, target)).isTrue();
  }

  @Test
  void shouldDeferBlockDeletionForRatisThreeBeforePromotionCompletes() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    List<State> deferredStates = Arrays.asList(
        State.OPEN,
        State.CLOSED_CATCHING_UP,
        State.PROMOTING,
        State.FALLBACK_COPY_PENDING);

    for (int i = 0; i < deferredStates.size(); i++) {
      long containerID = i + 1L;
      recordAssignment(subject, assignment(containerID, source, target,
          deferredStates.get(i)));
      assertThat(subject.shouldDeferBlockDeletion(container(containerID,
          HddsProtos.LifeCycleState.CLOSED))).isTrue();
    }
  }

  @Test
  void disabledDrDoesNotDeferBlockDeletion() {
    SCMDRReplicationManager subject = newManager(config());
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, source, target,
        State.CLOSED_CATCHING_UP));

    assertThat(subject.shouldDeferBlockDeletion(container(1L,
        HddsProtos.LifeCycleState.CLOSED))).isFalse();
  }

  @Test
  void shouldNotDeferBlockDeletionAfterPromotionCompletes() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, source, target, State.PROMOTED));

    assertThat(subject.shouldDeferBlockDeletion(container(1L,
        HddsProtos.LifeCycleState.CLOSED))).isFalse();
  }

  @Test
  void shouldNotDeferBlockDeletionWithoutRatisThreeAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignment(subject, assignment(1L, source, target,
        State.CLOSED_CATCHING_UP));

    assertThat(subject.shouldDeferBlockDeletion(container(1L,
        HddsProtos.LifeCycleState.CLOSED, ONE))).isFalse();
    assertThat(subject.shouldDeferBlockDeletion(container(2L,
        HddsProtos.LifeCycleState.CLOSED))).isFalse();
  }

  @Test
  void fallbackDispatchRefreshesSourcesOnEveryRetry() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails originalSource = sourceDn("dc1");
    DatanodeDetails replacementSource = sourceDn("dc1");
    DatanodeDetails nextSource = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(
        container(1L, LifeCycleState.CLOSED), replica(replacementSource));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink,
        nodeManagerFor(originalSource, replacementSource, nextSource, target), containerManager);
    SCMDRReplicationAssignment assignment = assignment(1L, originalSource, target, State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);

    subject.handleProgressReport(target,
        report(assignment, 3L, 7L, 1000L, Status.FALLBACK_REQUIRED, "DELTA_GAP"), 1100L);

    assertThat(sink.fullCopies()).singleElement().satisfies(command ->
        assertThat(command.getSourceDatanodes()).containsExactly(replacementSource));
    when(containerManager.getContainerReplicas(ContainerID.valueOf(1L)))
        .thenReturn(Collections.singleton(replica(nextSource)));

    subject.reconcileAssignments(2100L);

    assertThat(sink.fullCopies()).hasSize(2);
    assertThat(sink.fullCopies().get(1).getSourceDatanodes()).containsExactly(nextSource);
    assertThat(subject.getAssignment(1L).getSourceDns()).containsExactly(originalSource);
    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(assignment.getAssignmentEpoch());
    assertThat(subject.getAssignment(1L).getReassignmentCount()).isZero();
  }

  @Test
  void fallbackWithoutSourcesWaitsAndResumesAfterReplicaAppears() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails originalSource = sourceDn("dc1");
    DatanodeDetails replacementSource = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(container(1L, LifeCycleState.CLOSED));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink,
        nodeManagerFor(originalSource, replacementSource, target), containerManager);
    SCMDRReplicationAssignment assignment = assignment(1L, originalSource, target, State.CLOSED_CATCHING_UP);
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target, drReplica(1L, 3L, ContainerReplicaProto.State.OPEN, 1L));

    subject.handleProgressReport(target,
        report(assignment, 3L, 7L, 1000L, Status.FALLBACK_REQUIRED, "DELTA_GAP"), 1100L);
    subject.pauseAssignmentsReissue();
    subject.resumeAssignmentsReissue();
    GenericTestUtils.LogCapturer logs = GenericTestUtils.LogCapturer.captureLogs(SCMDRReplicationManager.LOG);
    try {
      subject.reconcileAssignments(2100L);
      assertThat(logs.getOutput()).doesNotContain("Reconciliation actions:", "Fallback retried for assignment");
    } finally {
      logs.stopCapturing();
    }

    assertThat(sink.commands).isEmpty();
    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.FALLBACK_COPY_PENDING);
    assertThat(subject.getAssignment(1L).getAssignmentEpoch()).isEqualTo(1L);
    assertThat(subject.getAssignment(1L).getReassignmentCount()).isZero();
    assertThat(getDrReplicaReport(subject, 1L)).isNotNull();
    when(containerManager.getContainerReplicas(ContainerID.valueOf(1L)))
        .thenReturn(Collections.singleton(replica(replacementSource)));

    subject.reconcileAssignments(3100L);

    assertThat(sink.fallbackCopyCommands()).singleElement().satisfies(command ->
        assertThat(command.getAssignmentEpoch()).isEqualTo(1L));
    assertThat(subject.getAssignment(1L).getSourceDns()).containsExactly(originalSource);

    // Once the partial DR replica is dropped, the full copy is pushed from the replacement source.
    subject.handleTargetReplicaCleanupComplete(target, 1L, 1L, 3500L);
    subject.reconcileAssignments(4100L);
    assertThat(sink.fullCopies()).singleElement().satisfies(fullCopy ->
        assertThat(fullCopy.getSourceDatanodes()).containsExactly(replacementSource));
  }

  @ParameterizedTest
  @CsvSource({"OPEN", "CLOSING", "QUASI_CLOSED"})
  void fallbackWaitsForContainerClosure(LifeCycleState state) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerManager containerManager = containerManagerFor(container(1L, state), replica(source));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink,
        nodeManagerFor(source, target), containerManager);
    SCMDRReplicationAssignment assignment = assignment(1L, source, target, State.OPEN);
    recordAssignment(subject, assignment);

    subject.handleProgressReport(target,
        report(assignment, 3L, 7L, 1000L, Status.FALLBACK_REQUIRED, "DELTA_GAP"), 1100L);
    subject.reconcileAssignments(2100L);

    assertThat(sink.commands).isEmpty();
    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.FALLBACK_COPY_PENDING);
    when(containerManager.getContainer(ContainerID.valueOf(1L))).thenReturn(container(1L, LifeCycleState.CLOSED));

    subject.reconcileAssignments(3100L);

    assertThat(sink.fullCopies()).singleElement().satisfies(command ->
        assertThat(command.getSourceDatanodes()).containsExactly(source));
  }

  @ParameterizedTest
  @CsvSource({
      "CLOSED, dc1, IN_SERVICE, HEALTHY, true",
      "CLOSED, dc1, DECOMMISSIONING, HEALTHY, true",
      "CLOSED, dc1, DECOMMISSIONED, HEALTHY, true",
      "CLOSED, dc1, ENTERING_MAINTENANCE, HEALTHY, true",
      "CLOSED, dc1, IN_MAINTENANCE, HEALTHY, true",
      "CLOSED, dc1, IN_SERVICE, STALE, false",
      "CLOSED, dc1, IN_SERVICE, DEAD, false",
      "OPEN, dc1, IN_SERVICE, HEALTHY, false",
      "QUASI_CLOSED, dc1, IN_SERVICE, HEALTHY, false",
      "UNHEALTHY, dc1, IN_SERVICE, HEALTHY, false",
      "CLOSED, dc2, IN_SERVICE, HEALTHY, false",
      "CLOSED, dc3, IN_SERVICE, HEALTHY, false",
      "CLOSED, unknown, IN_SERVICE, HEALTHY, false"
  })
  void fallbackFiltersReplicaStateHealthAndDataCenter(ContainerReplicaProto.State replicaState, String dataCenter,
      HddsProtos.NodeOperationalState operationalState, HddsProtos.NodeState health, boolean eligible)
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails originalSource = sourceDn("dc1");
    DatanodeDetails source = sourceDn(dataCenter);
    if ("unknown".equals(dataCenter)) {
      source.setNetworkLocation("/");
    }
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(source, target);
    when(nodeManager.getNodeStatus(source)).thenReturn(NodeStatus.valueOf(operationalState, health));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, nodeManager,
        containerManagerFor(container(1L, LifeCycleState.CLOSED), replica(source, replicaState, 7L)));
    recordAssignment(subject, assignment(1L, originalSource, target, State.FALLBACK_COPY_PENDING));

    subject.reconcileAssignments(1000L);

    if (eligible) {
      assertThat(sink.fullCopies()).singleElement().satisfies(command ->
          assertThat(command.getSourceDatanodes()).containsExactly(source));
    } else {
      assertThat(sink.commands).isEmpty();
    }
  }

  @ParameterizedTest
  @CsvSource({"7, 7, 6, false", "9, 7, 8, false", "9, 7, 9, true", "7, 9, 8, false",
      "7, 9, 9, true", "7, 9, 10, true", "7, 7, , false", "0, 0, 0, true", "-1, 0, 7, false"})
  void fallbackRequiresCurrentContainerAndAssignmentBcsid(long containerBcsid, long assignmentBcsid,
      Long replicaBcsid, boolean eligible) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerInfo container = new ContainerInfo.Builder().setContainerID(1L).setState(LifeCycleState.CLOSED)
        .setReplicationConfig(RatisReplicationConfig.getInstance(THREE)).setSequenceId(containerBcsid).build();
    ContainerReplica.ContainerReplicaBuilder replicaBuilder = ContainerReplica.newBuilder()
        .setContainerID(ContainerID.valueOf(1L)).setContainerState(ContainerReplicaProto.State.CLOSED)
        .setDatanodeDetails(source).setOriginNodeId(source.getID());
    if (replicaBcsid != null) {
      replicaBuilder.setSequenceId(replicaBcsid);
    }
    ContainerReplica replica = replicaBuilder.build();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink,
        nodeManagerFor(source, target), containerManagerFor(container, replica));
    recordAssignment(subject, assignment(1L, source, target, State.FALLBACK_COPY_PENDING).toBuilder()
        .setSourceBlockCommitSequenceId(assignmentBcsid).build());

    subject.reconcileAssignments(1000L);

    assertThat(sink.fullCopies()).hasSize(eligible ? 1 : 0);
  }

  @Test
  void fallbackExcludesTargetAndPartialDrReplicas() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails partialSource = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc1");
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink,
        nodeManagerFor(source, partialSource, target),
        containerManagerFor(container(1L, LifeCycleState.CLOSED), replica(source)));
    recordAssignment(subject, assignment(1L, partialSource, target, State.FALLBACK_COPY_PENDING));
    subject.recordDrReplicaReport(partialSource, drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L));

    subject.reconcileAssignments(1000L);

    assertThat(sink.fullCopies()).singleElement().satisfies(command ->
        assertThat(command.getSourceDatanodes()).containsExactly(source));
  }

  @Test
  void fallbackSkipsMissingContainerReplicasAndUnknownNodes() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerID containerID = ContainerID.valueOf(1L);
    NodeManager nodeManager = nodeManagerFor(target);
    ContainerManager containerManager = containerManagerFor(container(1L, LifeCycleState.CLOSED), replica(source));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, nodeManager, containerManager);
    recordAssignment(subject, assignment(1L, source, target, State.FALLBACK_COPY_PENDING));

    // Unknown node status cannot establish that a source is healthy.
    subject.reconcileAssignments(1000L);
    assertThat(sink.commands).isEmpty();
    when(nodeManager.getNodeStatus(source)).thenThrow(new NodeNotFoundException(source.getID()));
    subject.reconcileAssignments(2000L);
    assertThat(sink.commands).isEmpty();
    doReturn(NodeStatus.inServiceHealthy()).when(nodeManager).getNodeStatus(source);
    when(containerManager.getContainerReplicas(containerID)).thenThrow(new ContainerNotFoundException("missing"));
    subject.reconcileAssignments(3000L);
    assertThat(sink.commands).isEmpty();
    when(containerManager.getContainer(containerID)).thenThrow(new ContainerNotFoundException("missing"));
    subject.reconcileAssignments(4000L);
    assertThat(sink.commands).isEmpty();
    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.FALLBACK_COPY_PENDING);
  }

  /**
   * Datanodes only support push replication: the partial DR replica is
   * removed from the target first, then a full copy is pushed to it.
   */
  @Test
  void fallbackDropsPartialTargetReplicaBeforePushingFullCopy() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerID containerID = ContainerID.valueOf(1L);
    ContainerReplicaPendingOps pendingOps = new ContainerReplicaPendingOps(Clock.systemUTC(), null);
    SCMDRReplicationManager subject = new SCMDRReplicationManager(config, placementSuccess(target), sink,
        mock(SCMDRMetrics.class), SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerFor(source, target),
        containerManagerFor(container(1L, LifeCycleState.CLOSED), replica(source)), pendingOps, SCM_CONTAINER_SIZE,
        new TestStatefulServiceStateManager(true));
    setField(subject, "serviceStatus", SCMService.ServiceStatus.RUNNING);
    subject.disableAssignmentsReissue();
    recordAssignment(subject, assignment(1L, source, target, State.FALLBACK_COPY_PENDING));
    subject.recordDrReplicaReport(target, drReplica(1L, 5L, ContainerReplicaProto.State.OPEN, 1L));

    subject.reconcileAssignments(1000L);

    assertThat(sink.fallbackCopyTargets()).containsExactly(target);
    assertThat(sink.fallbackCopyCommands()).singleElement().satisfies(command -> {
      assertThat(command.getContainerID()).isEqualTo(1L);
      assertThat(command.getAssignmentEpoch()).isEqualTo(1L);
    });
    assertThat(sink.fullCopies()).isEmpty();

    // The target reports that the partial DR replica is deleted.
    subject.handleTargetReplicaCleanupComplete(target, 1L, 1L, 1500L);
    subject.reconcileAssignments(2000L);

    assertThat(sink.fallbackCopyCommands()).hasSize(1);
    assertThat(sink.fullCopies()).singleElement().satisfies(fullCopy -> {
      assertThat(fullCopy.getContainerID()).isEqualTo(1L);
      assertThat(fullCopy.getTarget()).isEqualTo(target);
      assertThat(fullCopy.getSourceDatanodes()).containsExactly(source);
    });

    // The pending ADD operation of the full copy suppresses another push.
    pendingOps.scheduleAddReplica(containerID, target, 0,
        ReplicateContainerCommand.toTarget(1L, target, HDDSVersion.DEFAULT_VERSION), Long.MAX_VALUE, 0L, 0L);
    subject.reconcileAssignments(3000L);

    assertThat(sink.fullCopies()).hasSize(1);
  }

  @Test
  void fullContainerReportRemovesMissingDrReplicaReportsOfTheDatanode() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails otherTarget = targetDn("dc2");
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), new RecordingCommandSink(),
        nodeManagerFor(target, otherTarget), containerManagerFor(container(1L, LifeCycleState.OPEN)));
    subject.recordDrReplicaReport(target, drReplica(1L, 5L, ContainerReplicaProto.State.OPEN, 1L));
    subject.recordDrReplicaReport(target, drReplica(2L, 5L, ContainerReplicaProto.State.OPEN, 2L));
    subject.recordDrReplicaReport(otherTarget, drReplica(1L, 5L, ContainerReplicaProto.State.OPEN, 1L));

    subject.removeMissingDrReplicaReports(target, Collections.singleton(2L));

    assertThat(getDrReplicaReports(subject))
        .extracting(report -> report.getContainerID() + "@" + report.getDatanode().getID())
        .containsExactlyInAnyOrder("2@" + target.getID(), "1@" + otherTarget.getID());
  }

  @Test
  void fallbackExcludesPendingDeletionAndRefreshesPendingOperations() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    ContainerID containerID = ContainerID.valueOf(1L);
    ContainerReplicaPendingOps pendingOps = new ContainerReplicaPendingOps(Clock.systemUTC(), null);
    pendingOps.scheduleDeleteReplica(containerID, source, 0, new DeleteContainerCommand(1L, true), Long.MAX_VALUE);
    SCMDRReplicationManager subject = new SCMDRReplicationManager(config, placementSuccess(target), sink,
        mock(SCMDRMetrics.class), SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerFor(source, target),
        containerManagerFor(container(1L, LifeCycleState.CLOSED), replica(source)), pendingOps, SCM_CONTAINER_SIZE,
        new TestStatefulServiceStateManager(true));
    setField(subject, "serviceStatus", SCMService.ServiceStatus.RUNNING);
    subject.disableAssignmentsReissue();
    recordAssignment(subject, assignment(1L, source, target, State.FALLBACK_COPY_PENDING));

    subject.reconcileAssignments(1000L);

    assertThat(sink.commands).isEmpty();
    pendingOps.completeDeleteReplica(containerID, source, 0);

    subject.reconcileAssignments(2000L);

    assertThat(sink.fullCopies()).singleElement().satisfies(command ->
        assertThat(command.getSourceDatanodes()).containsExactly(source));
  }

  @Test
  void fallbackRequiredWithoutKnownTargetReplicaSchedulesFullCopy() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source1 = sourceDn("dc1");
    DatanodeDetails source2 = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Arrays.asList(source1, source2))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    setFallbackSources(subject, 1L, 7L, source1, source2);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 0L, 7L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 1100L)).isTrue();

    SCMDRProgressState progress = getProgress(subject, 1L);
    assertThat(progress).isNotNull();
    assertThat(progress.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED);
    assertThat(progress.getFailureCode())
        .isEqualTo("DELTA_GAP");
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.fullCopies()).hasSize(1);
    assertThat(sink.fullCopyTargets()).containsExactly(target);
  }

  @Test
  void repeatedFallbackProgressSchedulesOnlyOneFullCopy() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    setFallbackSources(subject, 1L, 7L, source);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 0L, 7L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 1100L)).isTrue();
    assertThat(subject.handleProgressReport(target,
        report(assignment, 0L, 7L, 2000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 2100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.fullCopies()).hasSize(1);
  }

  @Test
  void fallbackRequiredSendsFallbackCopyCommand() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 3L, ContainerReplicaProto.State.OPEN));

    setFallbackSources(subject, 1L, 7L, source);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 3L, 7L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(subject.getAssignment(1L).getSourceBlockCommitSequenceId())
        .isEqualTo(7L);
    assertThat(sink.fallbackCopyCommands()).hasSize(1);
    assertThat(sink.fallbackCopyCommands().get(0).getAssignmentEpoch())
        .isEqualTo(1L);
    assertThat(sink.fallbackCopyTargets()).containsExactly(target);
    assertThat(sink.deleteCommands()).isEmpty();
    assertThat(sink.replicateCommands()).isEmpty();
  }

  @Test
  void fallbackRequiredCleansUpStalePartialDrTargetBeforeFullCopy()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 3L, ContainerReplicaProto.State.OPEN));
    setFallbackSources(subject, 1L, 7L, source);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 3L, 7L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP"), 1100L)).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.fallbackCopyCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(1L);
        });
    assertThat(sink.fallbackCopyTargets()).containsExactly(target);
    assertThat(sink.replicateCommands()).isEmpty();
  }

  @Test
  void targetReplicaCleanupCompleteDoesNotSendFallbackCopy() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.FALLBACK_COPY_PENDING)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    subject.handleTargetReplicaCleanupComplete(target, 1L, 1L, 1200L);

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.commands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"true", "false"})
  void abandonmentReleasesTargetAllocationOnlyAfterPersistence(boolean persisted) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithPendingContainerTracker(target);
    DatanodeInfo targetInfo = nodeManager.getNode(target.getID());
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    ContainerManager containerManager = containerManagerFor(container(1L, LifeCycleState.OPEN));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), new RecordingCommandSink(), null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false, nodeManager, containerManager);
    SCMDRReplicationAssignment assignment = subject.allocateOpenContainerAssignment(1L,
        Collections.singletonList(source), Collections.singletonList(target), 0L, SCM_CONTAINER_SIZE);
    assertThat(assignment).isNotNull();
    assertThat(nodeManager.hasAvailableSpace(targetInfo)).isFalse();
    when(containerManager.getContainer(ContainerID.valueOf(1L))).thenReturn(container(1L, LifeCycleState.DELETED));
    if (!persisted) {
      doReturn(null).when(stateManager).abandonAssignment(any(), anyLong(), any());
    }

    subject.reconcileAssignments(2_000L);

    assertThat(nodeManager.hasAvailableSpace(targetInfo)).isEqualTo(persisted);
    if (persisted) {
      assertThat(subject.getAssignment(1L)).isNull();
      assertThat(stateManager.getStaleReplicaCleanups()).hasSize(1);
      subject.handleTargetReplicaCleanupComplete(target, 1L, assignment.getAssignmentEpoch(), 3_000L);
      assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
      assertThat(nodeManager.hasAvailableSpace(targetInfo)).isTrue();
    } else {
      assertThat(subject.getAssignment(1L)).isEqualTo(assignment);
      assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    }
  }

  @Test
  void assignmentAbandonIsDisabledByDefault() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 100L);
    recordAssignmentInStateManager(stateManager, assignment);
    SCMDRReplicationManager subject = newManagerWithAssignmentsReissue(config,
        null, sink, null, stateManager, null, SCMContext.emptyContext(),
        Clock.systemUTC());
    ContainerManager containerManager = containerManagerFor(
        container(1L, HddsProtos.LifeCycleState.DELETED));
    setField(subject, "containerManager", containerManager);

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getContainerID()).isEqualTo(1L));
    verifyNoInteractions(containerManager);
  }

  @ParameterizedTest
  @CsvSource({"OPEN", "CLOSED_CATCHING_UP", "PROMOTING", "FALLBACK_COPY_PENDING"})
  void abandonsAssignmentWhenNormalReplicationSatisfiesTargetDc(State state) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails normalTarget = targetDn("dc2");
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 0L, state, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    ContainerInfo container = container(1L, HddsProtos.LifeCycleState.CLOSED);
    ContainerManager containerManager = containerManagerFor(container,
        replica(normalTarget, ContainerReplicaProto.State.CLOSED, 8L));
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target, normalTarget), containerManager);

    assertThat(subject.handleProgressReport(target, report(assignment, 0L, 7L, 1_000L,
        DRContainerReplicationReportProto.Status.STREAMING, ""), 2_000L)).isFalse();
    subject.handleSourceContainerState(container);
    subject.reconcileAssignments(2_000L);

    assertThat(subject.getAssignment(1L)).isNull();
    assertThat(subject.getProgressCheckpoint(1L)).isNull();
    assertThat(getProgress(subject, 1L)).isNull();
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
    assertThat(sink.drValidationCommands()).isEmpty();
    assertThat(sink.drPromoteCommands()).isEmpty();
    assertThat(sink.fullCopies()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement().satisfies(cleanup -> {
      assertThat(cleanup.getStaleDatanode()).isEqualTo(target);
      assertThat(cleanup.getStaleAssignmentEpoch()).isEqualTo(8L);
      assertThat(cleanup.getReason()).isEqualTo(SCMDRStaleReplicaCleanup.Reason.ABANDONED);
      assertThat(cleanup.getMessage()).isEqualTo("Normal replication satisfies target DC dc2 on datanode " +
          normalTarget.getUuidString() + " at final BCSID 7");
    });
    when(containerManager.getContainerReplicas(container.containerID())).thenReturn(Collections.emptySet());
    subject.reconcileAssignments(40_000L);
    assertThat(subject.getAssignment(1L)).isNull();
    assertThat(subject.canDeleteReplica(container, source, true)).isTrue();
    assertThat(subject.shouldDeferBlockDeletion(container)).isFalse();
  }

  @ParameterizedTest
  @CsvSource({"false", "true"})
  void abandonsAssignmentWithPendingTargetDcDelete(boolean deleteDuringRecheck) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails normalTarget = targetDn("dc2");
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 0L, State.OPEN, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    ContainerInfo container = container(1L, LifeCycleState.CLOSED);
    ContainerManager containerManager = containerManagerFor(container, replica(source), replica(normalTarget));
    ContainerReplicaPendingOps pendingOps = new ContainerReplicaPendingOps(Clock.systemUTC(), null);
    if (deleteDuringRecheck) {
      when(containerManager.getContainer(container.containerID())).thenReturn(container).thenAnswer(invocation -> {
        // A deletion is scheduled after initial eligibility, before the abandon recheck.
        pendingOps.scheduleDeleteReplica(container.containerID(), normalTarget, 0,
            new DeleteContainerCommand(1L, true), Long.MAX_VALUE);
        return container;
      });
    } else {
      pendingOps.scheduleDeleteReplica(container.containerID(), normalTarget, 0,
          new DeleteContainerCommand(1L, true), Long.MAX_VALUE);
    }
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target, normalTarget), containerManager);
    setField(subject, "containerReplicaPendingOps", pendingOps);

    subject.reconcileAssignments(2_000L);

    assertThat(pendingOps.getPendingOps(container.containerID())).hasSize(1);
    assertThat(subject.getAssignment(1L)).isNull();
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getReason()).isEqualTo(SCMDRStaleReplicaCleanup.Reason.ABANDONED));
    assertThat(sink.targetCleanupCommands()).hasSize(1);

    // Normal replication owns placement, but the abandoned DR target remains excluded until cleanup completes.
    when(containerManager.getContainerReplicas(container.containerID()))
        .thenReturn(Collections.singleton(replica(source)));
    List<DatanodeDetails> excludedNodes = new ArrayList<>();
    subject.addNormalReplicationTargetExclusions(container, excludedNodes);
    assertThat(excludedNodes).containsExactly(target);
    assertThat(subject.canDeleteReplica(container, source, true)).isTrue();
    assertThat(subject.shouldDeferBlockDeletion(container)).isFalse();
  }

  @ParameterizedTest
  @CsvSource({"OPEN,CLOSED,dc2,7,IN_SERVICE,HEALTHY",
      "QUASI_CLOSED,CLOSED,dc2,7,IN_SERVICE,HEALTHY",
      "CLOSED,OPEN,dc2,7,IN_SERVICE,HEALTHY",
      "CLOSED,QUASI_CLOSED,dc2,7,IN_SERVICE,HEALTHY",
      "CLOSED,CLOSED,dc1,7,IN_SERVICE,HEALTHY",
      "CLOSED,CLOSED,dc2,6,IN_SERVICE,HEALTHY",
      "CLOSED,CLOSED,dc2,7,IN_SERVICE,STALE",
      "CLOSED,CLOSED,dc2,7,IN_SERVICE,DEAD",
      "CLOSED,CLOSED,dc2,7,DECOMMISSIONING,HEALTHY",
      "CLOSED,CLOSED,dc2,7,ENTERING_MAINTENANCE,HEALTHY"})
  void retainsAssignmentWithoutQualifyingNormalReplica(HddsProtos.LifeCycleState containerState,
      ContainerReplicaProto.State replicaState, String replicaDc, long sequenceId,
      HddsProtos.NodeOperationalState operationalState, HddsProtos.NodeState nodeState) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails normalTarget = targetDn(replicaDc);
    NodeManager nodeManager = nodeManagerFor(target, normalTarget);
    when(nodeManager.getNodeStatus(normalTarget)).thenReturn(NodeStatus.valueOf(operationalState, nodeState));
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 0L, State.OPEN, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true, nodeManager,
        containerManagerFor(container(1L, containerState), replica(normalTarget, replicaState, sequenceId)));

    subject.reconcileAssignments(2_000L);

    assertThat(subject.getAssignment(1L)).isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.startTargetReplicationCommands()).hasSize(1);
  }

  @ParameterizedTest
  @CsvSource({"PROMOTING,8,false", "PROMOTING,8,true",
      "FALLBACK_COPY_PENDING,0,false", "FALLBACK_COPY_PENDING,0,true"})
  void normalTargetReportCompletesAssignmentWithAbandonEnabled(State state, long reportEpoch,
      boolean replicaAlreadyRecorded) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 7L, state, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    ContainerInfo container = container(1L, HddsProtos.LifeCycleState.CLOSED);
    ContainerManager containerManager = containerManagerFor(container);
    if (replicaAlreadyRecorded) {
      when(containerManager.getContainerReplicas(container.containerID()))
          .thenReturn(Collections.singleton(replica(target)));
    }
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target), containerManager);

    // DR pre-processing precedes insertion of the incoming normal replica into SCM's replica set.
    assertThat(subject.handleContainerReplicaReport(target, container,
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, reportEpoch))).isFalse();

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.PROMOTED);
    assertThat(sink.sourceCleanupDatanodes()).containsExactly(source);
    when(containerManager.getContainerReplicas(container.containerID()))
        .thenReturn(Collections.singleton(replica(target)));
    subject.handleSourceContainerState(container);
    subject.reconcileAssignments(2_000L);

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.PROMOTED);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.targetCleanupCommands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"OPEN", "CLOSED_CATCHING_UP", "PROMOTING", "FALLBACK_COPY_PENDING"})
  void retainsAssignmentWhenOnlyNormalReplicaIsOwnTarget(State state) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 7L, state, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    RecordingCommandSink sink = new RecordingCommandSink();
    ContainerInfo container = container(1L, LifeCycleState.CLOSED);
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target), containerManagerFor(container, replica(target)));

    subject.reconcileAssignments(2_000L);

    assertThat(subject.getAssignment(1L)).isNotNull();
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.targetCleanupCommands()).isEmpty();
  }

  @Test
  void normalReplicaAbandonRespectsFeatureGate() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails normalTarget = targetDn("dc2");
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 0L, State.OPEN, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target, normalTarget), containerManagerFor(
            container(1L, HddsProtos.LifeCycleState.CLOSED), replica(normalTarget)));

    subject.reconcileAssignments(2_000L);

    assertThat(subject.getAssignment(1L)).isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.startTargetReplicationCommands()).hasSize(1);
  }

  @Test
  void abandonsEveryUnfinishedAssignmentStateForDeletedSources()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    List<State> unfinishedStates = Arrays.asList(State.OPEN,
        State.CLOSED_CATCHING_UP, State.PROMOTING, State.FALLBACK_COPY_PENDING);
    ContainerManager containerManager = mock(ContainerManager.class);
    for (int i = 0; i < unfinishedStates.size(); i++) {
      long containerID = i + 1L;
      recordAssignmentInStateManager(stateManager,
          assignmentWithStateEnterTime(containerID,
              containerID + 10L, source, target, unfinishedStates.get(i),
              containerID * 100L));
      when(containerManager.getContainer(ContainerID.valueOf(containerID)))
          .thenReturn(container(containerID, HddsProtos.LifeCycleState.DELETED));
    }
    SCMDRReplicationAssignment promoted = assignmentWithStateEnterTime(5L,
        15L, source, target, State.PROMOTED, 500L);
    recordAssignmentInStateManager(stateManager, promoted);
    when(containerManager.getContainer(ContainerID.valueOf(5L)))
        .thenReturn(container(5L, HddsProtos.LifeCycleState.DELETED));
    stateManager.putProgressCheckpoint(checkpoint(1L, 11L,
        target.getUuidString(), 100L,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED)
        .toProtobuf());
    SCMDRMetrics metrics = mock(SCMDRMetrics.class);
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    SCMDRReplicationManager subject = newManager(config, placementPolicy, sink, metrics,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target), containerManager);

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignments()).containsExactly(promoted);
    assertThat(stateManager.getStaleReplicaCleanups()).hasSize(4)
        .allSatisfy(cleanup -> {
          assertThat(cleanup.getReason()).isEqualTo(
              SCMDRStaleReplicaCleanup.Reason.ABANDONED);
          assertThat(cleanup.getSupersedingAssignmentEpoch()).isZero();
          assertThat(cleanup.getMessage()).isEqualTo("Source container is DELETED");
        });
    assertThat(sink.targetCleanupCommands()).hasSize(4);
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
    assertThat(sink.drPromoteCommands()).isEmpty();
    assertThat(sink.fullCopies()).isEmpty();
    verify(metrics, times(4)).incrAssignmentAbandonCount();
  }

  @Test
  void logsSuccessfulAssignmentAbandonOnlyFromManager() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    recordAssignmentInStateManager(stateManager, assignment(1L, 8L, source, target, 0L, State.OPEN, 0));
    SCMDRReplicationManager subject = newManager(config, null, new RecordingCommandSink(), null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target), containerManagerFor(container(1L, HddsProtos.LifeCycleState.DELETED)));
    GenericTestUtils.LogCapturer managerLogs = GenericTestUtils.LogCapturer.captureLogs(SCMDRReplicationManager.LOG);
    GenericTestUtils.LogCapturer stateManagerLogs =
        GenericTestUtils.LogCapturer.captureLogs(SCMDRStateManagerImpl.class);
    try {
      subject.reconcileAssignments(2_000L);

      assertThat(managerLogs.getOutput()).containsOnlyOnce(
          "Abandoned DR assignment for container 1 epoch 8 state OPEN target " + target.getUuidString() +
              " message Source container is DELETED");
      assertThat(stateManagerLogs.getOutput()).doesNotContain("Abandoned DR assignment");

      recordAssignmentInStateManager(stateManager, assignment(1L, 9L, source, target, 0L, State.OPEN, 0));
      doReturn(null).when(stateManager).abandonAssignment(any(), eq(9L), any());
      managerLogs.clearOutput();
      subject.reconcileAssignments(3_000L);
      assertThat(managerLogs.getOutput()).doesNotContain("Abandoned DR assignment");

      doThrow(new IOException("ratis unavailable")).when(stateManager).abandonAssignment(any(), eq(9L), any());
      managerLogs.clearOutput();
      subject.reconcileAssignments(4_000L);
      assertThat(managerLogs.getOutput()).doesNotContain("Abandoned DR assignment");
    } finally {
      managerLogs.stopCapturing();
      stateManagerLogs.stopCapturing();
    }
  }

  @Test
  void assignmentAbandonUsesReconciliationOrderAndSuppressesOverflow()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    config.setAssignmentAbandonLimit(2);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment newest = assignmentWithStateEnterTime(1L, 11L,
        source, target, State.PROMOTING, 300L);
    SCMDRReplicationAssignment olderHigherID = assignmentWithStateEnterTime(
        3L, 13L, source, target, State.OPEN, 100L);
    SCMDRReplicationAssignment olderLowerID = assignmentWithStateEnterTime(
        2L, 12L, source, target, State.OPEN, 100L);
    recordAssignmentInStateManager(stateManager, newest);
    recordAssignmentInStateManager(stateManager, olderHigherID);
    recordAssignmentInStateManager(stateManager, olderLowerID);
    ContainerManager containerManager = mock(ContainerManager.class);
    DatanodeDetails normalTarget = targetDn("dc2");
    for (long containerID = 1L; containerID <= 3L; containerID++) {
      when(containerManager.getContainer(ContainerID.valueOf(containerID)))
          .thenReturn(container(containerID, containerID == 3L ?
              HddsProtos.LifeCycleState.DELETED : HddsProtos.LifeCycleState.CLOSED));
      when(containerManager.getContainerReplicas(ContainerID.valueOf(containerID)))
          .thenReturn(Collections.singleton(replica(containerID, normalTarget,
              ContainerReplicaProto.State.CLOSED, 7L)));
    }
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target, normalTarget), containerManager);

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignments()).containsExactly(olderHigherID);
    assertThat(stateManager.getStaleReplicaCleanups())
        .extracting(SCMDRStaleReplicaCleanup::getContainerID)
        .containsExactlyInAnyOrder(1L, 2L);
    assertThat(sink.targetCleanupCommands())
        .extracting(DRCleanupStaleTargetContainerCommand::getContainerID)
        .containsExactly(1L, 2L);
    assertThat(sink.startTargetReplicationCommands()).isEmpty();
    assertThat(subject.handleProgressReport(target, report(olderHigherID, 0L, 7L, 2_000L,
        DRContainerReplicationReportProto.Status.STREAMING, ""), 3_000L)).isFalse();
    assertThat(getProgress(subject, 3L)).isNull();
  }

  @Test
  void assignmentAbandonPreservesReissuePriorityForOtherAssignments() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    config.setAssignmentAbandonLimit(1);
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRMetrics metrics = mock(SCMDRMetrics.class);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    List<SCMDRReplicationAssignment> assignments = Arrays.asList(
        assignmentWithStateEnterTime(1L, 11L, source, target, State.OPEN, 100L),
        assignmentWithStateEnterTime(2L, 12L, source, target, State.PROMOTING, 200L),
        assignmentWithStateEnterTime(3L, 13L, source, target, State.OPEN, 300L),
        assignmentWithStateEnterTime(4L, 14L, source, target, State.CLOSED_CATCHING_UP, 400L),
        assignmentWithStateEnterTime(5L, 15L, source, target, State.PROMOTING, 500L),
        assignmentWithStateEnterTime(6L, 16L, source, target, State.OPEN, 600L));
    ContainerManager containerManager = mock(ContainerManager.class);
    for (SCMDRReplicationAssignment assignment : assignments) {
      recordAssignmentInStateManager(stateManager, assignment);
      ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
      when(containerManager.getContainer(containerID)).thenReturn(container(containerID.getId(),
          containerID.getId() <= 2L ? HddsProtos.LifeCycleState.DELETED : HddsProtos.LifeCycleState.OPEN));
    }
    when(containerManager.getContainer(ContainerID.valueOf(6L)))
        .thenThrow(new ContainerNotFoundException("6"));
    SCMDRReplicationManager subject = newManager(config, null, sink, metrics, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), true, nodeManagerFor(target), containerManager);

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignment(ContainerID.valueOf(2L))).isNull();
    assertThat(stateManager.getAssignments()).containsExactlyInAnyOrder(
        assignments.get(0), assignments.get(2), assignments.get(3), assignments.get(4), assignments.get(5));
    assertThat(sink.targetCleanupCommands()).extracting(DRCleanupStaleTargetContainerCommand::getContainerID)
        .containsExactly(2L);
    assertThat(sink.commands()).filteredOn(command -> !(command instanceof DRCleanupStaleTargetContainerCommand))
        .extracting(command -> command instanceof DRPromoteTargetContainerCommand ?
            ((DRPromoteTargetContainerCommand) command).getContainerID() :
            ((DRStartTargetContainerReplicationCommand) command).getContainerID())
        .containsExactly(5L, 4L, 3L);
    verify(metrics).setMissingSourceContainerAssignmentCount(1);
  }

  @Test
  void failedAssignmentAbandonCountsAgainstLimitAndSuppressesNormalWork() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    config.setAssignmentAbandonLimit(1);
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRMetrics metrics = mock(SCMDRMetrics.class);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    List<SCMDRReplicationAssignment> assignments = Arrays.asList(
        assignmentWithStateEnterTime(1L, 11L, source, target, State.OPEN, 100L),
        assignmentWithStateEnterTime(2L, 12L, source, target, State.PROMOTING, 200L),
        assignmentWithStateEnterTime(3L, 13L, source, target, State.OPEN, 300L));
    ContainerManager containerManager = mock(ContainerManager.class);
    for (SCMDRReplicationAssignment assignment : assignments) {
      recordAssignmentInStateManager(stateManager, assignment);
      ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
      when(containerManager.getContainer(containerID)).thenReturn(container(containerID.getId(),
          containerID.getId() <= 2L ? HddsProtos.LifeCycleState.DELETED : HddsProtos.LifeCycleState.OPEN));
    }
    doThrow(new IOException("ratis unavailable")).when(stateManager).abandonAssignment(any(), eq(12L), any());
    SCMDRReplicationManager subject = newManager(config, null, sink, metrics, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), true, nodeManagerFor(target), containerManager);

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignments()).containsExactlyInAnyOrderElementsOf(assignments);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).singleElement().isInstanceOfSatisfying(
        DRStartTargetContainerReplicationCommand.class, command -> assertThat(command.getContainerID()).isEqualTo(3L));
    verify(metrics, never()).incrAssignmentAbandonCount();
  }

  @Test
  void missingSourceContainerQuarantinesAssignmentWithoutCommands()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRMetrics metrics = mock(SCMDRMetrics.class);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 100L);
    recordAssignmentInStateManager(stateManager, assignment);
    SCMDRReplicationManager subject = newManager(config, null, sink, metrics,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target),
        missingContainerManagerFor(ContainerID.valueOf(1L)));

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
    verify(metrics).setMissingSourceContainerAssignmentCount(1);
  }

  @Test
  void deletedSourceProgressDoesNotCheckpointOrReassign() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails oldTarget = targetDn("dc2");
    DatanodeDetails newTarget = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source,
        oldTarget, 12L, State.OPEN, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    NodeManager nodeManager = mock(NodeManager.class);
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(source, oldTarget, newTarget));
    SCMDRReplicationManager subject = newManager(config,
        placementSuccess(newTarget), sink, null, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), false, nodeManager,
        containerManagerFor(
            container(1L, HddsProtos.LifeCycleState.DELETED)));

    assertThat(subject.handleProgressReport(oldTarget,
        report(1L, 8L, 0L, 12L, 1000L, source, oldTarget,
            DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED)
            .toBuilder()
            .setFailureCode("TARGET_CONTAINER_EXISTS")
            .build(), 2000L)).isFalse();

    assertThat(stateManager.getProgress(ContainerID.valueOf(1L))).isNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .isNull();
    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"CHECKSUM_VALIDATED,false", "CHECKSUM_MISMATCH,false",
      "REASSIGNMENT_REQUIRED,false", "FALLBACK_REQUIRED,false",
      "CHECKSUM_VALIDATED,true", "CHECKSUM_MISMATCH,true",
      "REASSIGNMENT_REQUIRED,true", "FALLBACK_REQUIRED,true"})
  void acceptedProgressRechecksAbandonAfterCheckpoint(
      DRContainerReplicationReportProto.Status status, boolean sourceDeleted) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails normalTarget = targetDn("dc2");
    DatanodeDetails replacementTarget = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 7L,
        State.CLOSED_CATCHING_UP, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    ContainerInfo container = container(1L, HddsProtos.LifeCycleState.CLOSED);
    ContainerReplica sourceReplica = replica(source);
    ContainerManager containerManager = containerManagerFor(container, sourceReplica);
    doAnswer(invocation -> {
      invocation.callRealMethod();
      // Model a container report arriving while the checkpoint is being persisted.
      if (sourceDeleted) {
        when(containerManager.getContainer(container.containerID()))
            .thenReturn(container(1L, HddsProtos.LifeCycleState.DELETED));
      } else {
        when(containerManager.getContainerReplicas(container.containerID()))
            .thenReturn(new HashSet<>(Arrays.asList(sourceReplica, replica(normalTarget))));
      }
      return null;
    }).when(stateManager).putProgressCheckpoint(any());
    SCMDRReplicationManager subject = newManager(config, placementSuccess(replacementTarget), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(source, target, normalTarget, replacementTarget), containerManager);
    DRContainerReplicationReportProto report = validatedReport(assignment, source, 1_000L).toBuilder()
        .setStatus(status).setFailureCode("TARGET_CONTAINER_EXISTS").build();

    assertThat(subject.handleProgressReport(target, report, 2_000L)).isTrue();

    assertThat(subject.getProgressCheckpoint(1L)).isNotNull();
    assertThat(subject.getAssignment(1L)).isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
    assertThat(sink.commands()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"false", "true"})
  void sourceLifecycleRechecksAbandonBeforeValidation(boolean sourceDeleted) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails normalTarget = targetDn("dc2");
    SCMDRStateManager stateManager = spy(SCMDRStateManagerTestUtil.newInMemoryStateManager());
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source, target, 0L, State.OPEN, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    stateManager.putProgress(SCMDRProgressState.fromReport(
        report(assignment, 7L, 7L, 1_000L, Status.CAUGHT_UP_CLOSED, ""), 0L));
    ContainerInfo container = container(1L, LifeCycleState.CLOSED);
    ContainerReplica sourceReplica = replica(source);
    ContainerManager containerManager = containerManagerFor(container, sourceReplica);
    doAnswer(invocation -> {
      Object result = invocation.callRealMethod();
      // Eligibility changes while the source lifecycle transition is persisted.
      if (sourceDeleted) {
        when(containerManager.getContainer(container.containerID())).thenReturn(container(1L, LifeCycleState.DELETED));
      } else {
        when(containerManager.getContainerReplicas(container.containerID()))
            .thenReturn(new HashSet<>(Arrays.asList(sourceReplica, replica(normalTarget))));
      }
      return result;
    }).when(stateManager).transitionAssignment(any(), eq(8L),
        eq(SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.SOURCE_CLOSED), anyLong(), eq(7L));
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, placementSuccess(target), sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target, normalTarget), containerManager);

    subject.handleSourceContainerState(container);

    assertThat(subject.getAssignment(1L).getState()).isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.commands()).isEmpty();
    verify(containerManager).getContainer(container.containerID());
  }

  @Test
  void deletedSourceCaughtUpProgressDoesNotValidate() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L,
        Collections.singletonList(source), target, "dc1", "dc2", 12L,
        State.CLOSED_CATCHING_UP);
    ContainerManager containerManager = containerManagerFor(
        container(1L, HddsProtos.LifeCycleState.DELETED),
        replica(1L, source, ContainerReplicaProto.State.CLOSED, 12L));
    SCMDRReplicationManager subject = newManager(config, null, sink,
        mock(NodeManager.class), containerManager);
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        report(assignment, 12L, 12L, 1000L,
            DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED, ""),
        2000L)).isFalse();

    assertThat(getProgress(subject, 1L)).isNull();
    assertThat(subject.getProgressCheckpoint(1L)).isNull();
    assertThat(sink.drValidationCommands()).isEmpty();
  }

  @Test
  void deletedSourceValidationReportDoesNotPromote() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L,
        Collections.singletonList(source), target, "dc1", "dc2", 12L,
        State.CLOSED_CATCHING_UP);
    SCMDRReplicationManager subject = newManager(config, null, sink,
        mock(NodeManager.class), containerManagerFor(
            container(1L, HddsProtos.LifeCycleState.DELETED)));
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        validatedReport(assignment, source, 1000L), 2000L)).isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.drPromoteCommands()).isEmpty();
  }

  @Test
  void deletedSourceChecksumMismatchDoesNotFallback() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L,
        Collections.singletonList(source), target, "dc1", "dc2", 12L,
        State.CLOSED_CATCHING_UP);
    SCMDRReplicationManager subject = newManager(config, null, sink,
        mock(NodeManager.class), containerManagerFor(
            container(1L, HddsProtos.LifeCycleState.DELETED)));
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        checksumMismatchReport(assignment, source, 1000L), 2000L))
        .isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(sink.fallbackCopyCommands()).isEmpty();
  }

  @Test
  void missingSourceProgressDoesNotMutateAssignment() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignment(1L, 8L, source,
        target, 12L, State.OPEN, 0);
    recordAssignmentInStateManager(stateManager, assignment);
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target),
        missingContainerManagerFor(ContainerID.valueOf(1L)));

    assertThat(subject.handleProgressReport(target,
        report(assignment, 0L, 12L, 1000L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "SOURCE_CLOSED_TARGET_EMPTY"), 2000L)).isFalse();

    assertThat(stateManager.getProgress(ContainerID.valueOf(1L))).isNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .isNull();
    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .isEqualTo(assignment);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void nonDeletedAssignmentsContinueNormalReconciliation() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = assignmentWithStateEnterTime(
        1L, 7L, source, target, State.OPEN, 100L);
    recordAssignmentInStateManager(stateManager, assignment);
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), true,
        nodeManagerFor(target), containerManagerFor(
            container(1L, HddsProtos.LifeCycleState.OPEN)));

    subject.reconcileAssignments(2_000L);

    assertThat(stateManager.getAssignment(ContainerID.valueOf(1L)))
        .isEqualTo(assignment);
    assertThat(sink.startTargetReplicationCommands()).singleElement()
        .satisfies(command -> assertThat(command.getContainerID()).isEqualTo(1L));
  }

  @Test
  void deletedSourceCleanupRetriesAreLimitedAndNeverSentFirst()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonLimit(2);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails target = targetDn("dc2");
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        10L, target, 10L, 11L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        1_000L, 1_000L, 0L).toProtobuf());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, target, 1L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        1_000L, 1_000L, 1_000L).toProtobuf());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        3L, target, 3L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        1_000L, 1_000L, 0L).toProtobuf());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        2L, target, 2L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        1_000L, 1_000L, 0L).toProtobuf());
    SCMDRReplicationManager subject = newManager(config, null, sink, null,
        stateManager, null, SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(target), testContainerManager());

    subject.reconcileAssignments(40_000L);

    assertThat(sink.targetCleanupCommands())
        .extracting(DRCleanupStaleTargetContainerCommand::getContainerID)
        .containsExactly(10L, 2L, 3L);

    config.setAssignmentAbandonLimit(1);
    subject.reconcileAssignments(80_000L);

    assertThat(sink.targetCleanupCommands())
        .extracting(DRCleanupStaleTargetContainerCommand::getContainerID)
        .containsExactly(10L, 2L, 3L, 10L, 1L);
    assertThat(stateManager.getStaleReplicaCleanups())
        .filteredOn(cleanup -> cleanup.getContainerID() == 10L).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getReason())
            .isEqualTo(SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE));
    assertThat(stateManager.getStaleReplicaCleanups())
        .filteredOn(cleanup -> cleanup.getReason() == SCMDRStaleReplicaCleanup.Reason.ABANDONED).hasSize(3);
  }

  @ParameterizedTest
  @CsvSource({"ENTERING_MAINTENANCE", "IN_MAINTENANCE"})
  void reconcilesAbandonedCleanupDuringMaintenance(HddsProtos.NodeOperationalState operationalState) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setAssignmentAbandonEnabled(true);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(target);
    when(nodeManager.getNodeStatus(target)).thenReturn(NodeStatus.valueOf(operationalState,
        HddsProtos.NodeState.HEALTHY, 3_600L));
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    recordAssignmentInStateManager(stateManager,
        assignmentWithStateEnterTime(1L, 8L, source, target, State.OPEN, 100L));
    SCMDRStaleReplicaCleanup reassignedCleanup = new SCMDRStaleReplicaCleanup(2L, target, 9L, 10L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, 100L, 100L, 0L);
    stateManager.putStaleReplicaCleanup(reassignedCleanup.toProtobuf());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), false, nodeManager,
        containerManagerFor(container(1L, LifeCycleState.DELETED)));

    subject.reconcileAssignments(1_000L);

    assertThat(subject.getAssignment(1L)).isNull();
    assertThat(sink.targetCleanupDatanodes()).containsExactly(target);
    assertThat(sink.targetCleanupCommands()).singleElement().satisfies(command -> {
      assertThat(command.getContainerID()).isEqualTo(1L);
      assertThat(command.getAssignmentEpoch()).isEqualTo(8L);
    });
    subject.handleTargetReplicaCleanupComplete(target, 1L, 8L, 2_000L);
    assertThat(stateManager.getStaleReplicaCleanups()).extracting(SCMDRStaleReplicaCleanup::getKey)
        .containsExactly(reassignedCleanup.getKey());
  }

  @ParameterizedTest
  @CsvSource({"ENTERING_MAINTENANCE, STALE", "IN_MAINTENANCE, HEALTHY_READONLY", "DECOMMISSIONING, HEALTHY"})
  void retainsAbandonedCleanupForIneligibleTargets(HddsProtos.NodeOperationalState operationalState,
      HddsProtos.NodeState health) throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    DatanodeDetails target = targetDn("dc2");
    NodeManager nodeManager = nodeManagerFor(target);
    when(nodeManager.getNodeStatus(target)).thenReturn(NodeStatus.valueOf(operationalState, health));
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(1L, target, 8L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED, 100L, 100L, 0L);
    stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink, null, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), false, nodeManager, null);

    subject.reconcileAssignments(1_000L);

    assertThat(sink.targetCleanupCommands()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement().satisfies(pending -> {
      assertThat(pending.getKey()).isEqualTo(cleanup.getKey());
      assertThat(pending.getLastCommandTime()).isZero();
    });
  }

  @Test
  void reconcileRetriesStaleCleanupRowsForHealthyTargets()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    RecordingCommandSink sink = new RecordingCommandSink();
    DatanodeDetails staleTarget = targetDn("dc2");
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodeStatus(staleTarget))
        .thenReturn(NodeStatus.inServiceHealthy());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget, 8L, 9L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        1000L, 1000L, 0L).toProtobuf());
    SCMDRReplicationManager subject =
        newManager(config, null, sink, null, stateManager, null, null,
            Clock.systemUTC(), false, nodeManager, null);

    subject.reconcileAssignments(2000L);

    assertThat(sink.targetCleanupDatanodes()).containsExactly(staleTarget);
    assertThat(sink.targetCleanupCommands()).singleElement()
        .satisfies(command -> assertThat(command.getAssignmentEpoch())
            .isEqualTo(8L));
    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getLastCommandTime())
            .isEqualTo(2000L));
  }

  @Test
  void rejectsMissingNodeManager() {
    TestSCMDRReplicationConfig config = config();
    assertThatThrownBy(() -> new SCMDRReplicationManager(config,
        mock(SCMDRPlacementPolicy.class), (target, command) -> { },
        mock(SCMDRMetrics.class),
        SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
        SCMContext.emptyContext(), Clock.systemUTC(), null,
        testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), 1024L))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void reportIncludesPendingStaleCleanupRows() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails staleTarget1 = targetDn("dc2");
    DatanodeDetails staleTarget2 = targetDn("dc2");
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget1, 8L, 9L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        1000L, 1000L, 0L).toProtobuf());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        2L, staleTarget2, 3L, 4L,
        SCMDRStaleReplicaCleanup.Reason.TARGET_CONTAINER_EXISTS,
        1000L, 1000L, 0L).toProtobuf());
    SCMDRReplicationManager subject =
        newManager(config, null, (target, command) -> { }, null, stateManager,
            null);

    SCMDRReport report = getReport(subject, 10, 2000L);

    assertThat(report.getDeletionPendingCount()).isEqualTo(2);
  }

  @Test
  void targetReplicaAbsenceDeletesOnlyMatchingEpochCleanupRow()
      throws IOException {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails staleTarget = targetDn("dc2");
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget, 8L, 9L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        1000L, 1000L, 0L).toProtobuf());
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget, 9L, 10L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        1000L, 1000L, 0L).toProtobuf());
    SCMDRReplicationManager subject =
        newManager(config, null, (target, command) -> { }, null, stateManager,
            null);
    subject.handleTargetReplicaCleanupComplete(targetDn("dc2"), 1L, 8L,
        1_500L);
    assertThat(stateManager.getStaleReplicaCleanups()).hasSize(2);
    subject.handleTargetReplicaCleanupComplete(staleTarget, 1L, 8L, 2000L);

    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(cleanup -> assertThat(cleanup.getStaleAssignmentEpoch())
            .isEqualTo(9L));
    assertThat(getDrReplicaReports(subject)).isEmpty();
  }

  @Test
  void deletedReplicaAcknowledgesCleanupAfterContainerMetadataIsPurged()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails staleTarget = targetDn("dc2");
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget, 8L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        1000L, 1000L, 0L).toProtobuf());
    SCMDRReplicationManager subject = newManager(config, null,
        (target, command) -> { }, null, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(staleTarget),
        missingContainerManagerFor(ContainerID.valueOf(1L)));

    assertThat(subject.handleContainerReplicaReport(staleTarget, null,
        drReplica(1L, 7L, ContainerReplicaProto.State.DELETED, 8L)))
        .isFalse();

    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void epochlessDeletedReplicaDoesNotAcknowledgeCleanup() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails staleTarget = targetDn("dc2");
    stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(
        1L, staleTarget, 8L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        1000L, 1000L, 0L).toProtobuf());
    SCMDRReplicationManager subject = newManager(config, null,
        (target, command) -> { }, null, stateManager, null,
        SCMContext.emptyContext(), Clock.systemUTC(), false,
        nodeManagerFor(staleTarget), testContainerManager());

    subject.handleContainerReplicaReport(staleTarget,
        container(1L, HddsProtos.LifeCycleState.DELETED),
        drReplica(1L, 7L, ContainerReplicaProto.State.DELETED));

    assertThat(stateManager.getStaleReplicaCleanups()).hasSize(1);
  }

  @Test
  void targetReplicaAbsenceWhenNotRunningOnlyUpdatesVolatileReport() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(false);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.FALLBACK_COPY_PENDING)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    subject.recordDrReplicaReport(target,
        drReplica(1L, 3L, ContainerReplicaProto.State.OPEN, 1L));
    assertThat(getDrReplicaReport(subject, 1L)).isNotNull();

    subject.handleTargetReplicaCleanupComplete(target, 1L, 1L, 1200L);

    assertThat(getDrReplicaReport(subject, 1L)).isNull();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void normalFullCopyTargetReportPromotedFallbackAssignment() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.FALLBACK_COPY_PENDING)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    ContainerInfo closed = container(1L, HddsProtos.LifeCycleState.CLOSED);

    assertThat(subject.handleContainerReplicaReport(target, closed,
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED))).isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
    assertThat(sink.drValidationCommands()).isEmpty();
    assertThat(sink.sourceCleanupDatanodes()).containsExactly(source);
  }

  @Test
  void invalidNormalReplicaReportsDoNotCompleteFallbackCopy() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails otherTarget = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.FALLBACK_COPY_PENDING)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    ContainerInfo closed = container(1L, HddsProtos.LifeCycleState.CLOSED);

    assertThat(subject.handleContainerReplicaReport(otherTarget, closed,
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED))).isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);

    assertThat(subject.handleContainerReplicaReport(target, closed,
        normalReplica(1L, 7L, ContainerReplicaProto.State.OPEN))).isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);

    assertThat(subject.handleContainerReplicaReport(target, closed,
        normalReplica(1L, 6L, ContainerReplicaProto.State.CLOSED))).isFalse();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.deleteCommands()).isEmpty();
    assertThat(sink.replicateCommands()).isEmpty();
    assertThat(sink.sourceCleanupDatanodes()).isEmpty();
  }

  @Test
  void reconcilePromotesFromPersistedCaughtUpClosedCheckpoint() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRStateManager stateManager = SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(config, null, sink, null, stateManager,
            null);
    subject.disableAssignmentsReissue();
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(12L)
        .setState(State.CLOSED_CATCHING_UP)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    setValidationSource(subject, 1L, source, 12L);
    stateManager.putProgressCheckpoint(checkpoint(1L, 9L,
        target.getUuidString(), 12L, 12L,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED)
        .toProtobuf());

    subject.reconcileAssignments(2000L);

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(sink.drValidationCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(1L);
          assertThat(command.getAssignmentEpoch()).isEqualTo(9L);
          assertThat(command.getFinalBlockCommitSequenceId()).isEqualTo(12L);
        });
  }

  @Test
  void reconcileSchedulesFallbackFromPersistedFallbackCheckpoint()
      throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(config, null, sink, null, stateManager,
            null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(0L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);
    stateManager.putProgressCheckpoint(checkpoint(1L, 9L,
        target.getUuidString(), 0L,
        DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED)
        .toProtobuf());

    setFallbackSources(subject, 1L, 100L, source);

    subject.reconcileAssignments(2000L);

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(sink.fullCopies()).hasSize(1);
    assertThat(sink.fullCopyTargets()).containsExactly(target);
  }

  @Test
  void progressReportFromNonTargetDatanodeIsIgnored() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(config, null, sink, null, stateManager,
            null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    DatanodeDetails staleTarget = targetDn("dc2");

    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.CLOSED_CATCHING_UP)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(staleTarget,
        report(1L, 9L, 7L, 7L, 1000L, source,
            target, DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED),
        1100L)).isFalse();

    assertThat(getProgress(subject, 1L)).isNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(1L)))
        .isNull();
    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void markPromotedDoesNotSendCleanupCommandToSourceDatanodes() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source1 = sourceDn("dc1");
    DatanodeDetails source2 = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Arrays.asList(source1, source2))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        drReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 1L))).isTrue();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(sink.sourceCleanupCommands()).isEmpty();
    assertThat(sink.sourceCleanupDatanodes()).isEmpty();
  }

  @Test
  void promotedAssignmentSendsBestEffortCleanupToOriginalSources() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config, null, sink);
    DatanodeDetails source1 = sourceDn("dc1");
    DatanodeDetails source2 = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Arrays.asList(source1, source2))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTING)
        .setPreviousState(State.CLOSED_CATCHING_UP)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED, 9L)))
        .isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
    assertThat(sink.sourceCleanupDatanodes()).containsExactly(source1, source2);
    assertThat(sink.sourceCleanupCommands()).hasSize(2).allSatisfy(command -> {
      assertThat(command.getContainerID()).isEqualTo(1L);
      assertThat(command.getAssignmentEpoch()).isEqualTo(9L);
      assertThat(command.getSourceFinalBlockCommitSequenceId()).isEqualTo(7L);
    });
  }

  @Test
  void cleanupDoesNotDeletePromotedAssignmentBeforeGracePeriod() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setPromotedAssignmentRetention(Duration.ofMinutes(5));
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(config, null,
            new RecordingCommandSink(), null, stateManager, null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .setCreatedTime(1000L)
        .setStateEnterTime(1000L)
        .setUpdatedTime(1000L)
        .build();
    when(stateManager.getAssignments()).thenReturn(
        Collections.singletonList(assignment));

    subject.reconcileAssignments(1000L + Duration.ofMinutes(5)
        .toMillis() - 1);

    verify(stateManager, times(2)).getAssignments();
    verify(stateManager).getProgressCheckpoint(ContainerID.valueOf(1L));
    verify(stateManager).getAssignment(ContainerID.valueOf(1L));
    verify(stateManager).getProgressCheckpoints();
    verify(stateManager).getProgressStates();
    verify(stateManager).getDrReplicaReports();
    verify(stateManager, times(2)).getStaleReplicaCleanups();
    verifyNoMoreInteractions(stateManager);
  }

  @Test
  void cleanupDeletesPromotedAssignmentAfterGracePeriod() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    config.setPromotedAssignmentRetention(Duration.ofMinutes(5));
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(config, null,
            new RecordingCommandSink(), null, stateManager, null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .setCreatedTime(1000L)
        .setStateEnterTime(1000L)
        .setUpdatedTime(1000L)
        .build();
    when(stateManager.getAssignments()).thenReturn(
        Collections.singletonList(assignment));

    subject.reconcileAssignments(1000L + Duration.ofMinutes(5)
        .toMillis());

    verify(stateManager).deleteState(
        HddsProtos.ContainerID.newBuilder().setId(1L).build(), 9L);
  }

  @Test
  void clearsActionTimersOnlyAfterSuccessfulAssignmentDeletion()
      throws Exception {
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(config(), null,
        new RecordingCommandSink(), null, stateManager, null);
    SCMDRReplicationAssignment assignment = assignment(1L, 9L,
        sourceDn("dc1"), targetDn("dc2"), 7L, State.PROMOTED, 0);
    HddsProtos.ContainerID containerID =
        HddsProtos.ContainerID.newBuilder().setId(1L).build();
    when(stateManager.deleteState(containerID, 9L)).thenReturn(false, true);
    List<String> timerMapNames = Arrays.asList(
        "lastPromotionCommandTimeByContainer",
        "lastStartCommandTimeByContainer",
        "lastReassignmentTimeByContainer",
        "missingProgressStartTimeByContainer");
    timerMapNames.forEach(name -> actionTimerMap(subject, name).put(1L, 1L));

    assertThat(invokeDeleteAssignmentState(subject, assignment)).isFalse();

    timerMapNames.forEach(name ->
        assertThat(actionTimerMap(subject, name)).containsKey(1L));

    assertThat(invokeDeleteAssignmentState(subject, assignment)).isTrue();

    timerMapNames.forEach(name ->
        assertThat(actionTimerMap(subject, name)).doesNotContainKey(1L));
    verify(stateManager, times(2)).deleteState(containerID, 9L);
  }

  @Test
  void disablingDrClearsAllActionTimers() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRReplicationManager subject = newManager(config);
    List<String> timerMapNames = Arrays.asList(
        "lastPromotionCommandTimeByContainer",
        "lastStartCommandTimeByContainer",
        "lastReassignmentTimeByContainer",
        "missingProgressStartTimeByContainer");
    timerMapNames.forEach(name -> actionTimerMap(subject, name).put(1L, 1L));

    subject.setDrEnabled(false);

    timerMapNames.forEach(name -> assertThat(actionTimerMap(subject, name))
        .isEmpty());
  }

  @Test
  void disablingDrFencesInFlightActionTimerUpdates() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    CountDownLatch commandStarted = new CountDownLatch(1);
    CountDownLatch releaseCommand = new CountDownLatch(1);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManagerWithAssignmentsReissue(config,
        null, (target, command) -> {
          commandStarted.countDown();
          boolean interrupted = false;
          while (true) {
            try {
              releaseCommand.await();
              break;
            } catch (InterruptedException e) {
              interrupted = true;
            }
          }
          if (interrupted) {
            Thread.currentThread().interrupt();
          }
        }, null, stateManager, null, null);
    recordAssignment(subject, assignment(1L, 1L, sourceDn("dc1"),
        targetDn("dc2"), 7L, State.OPEN, 0));

    subject.start();
    try {
      assertThat(commandStarted.await(5, TimeUnit.SECONDS)).isTrue();
      subject.setDrEnabled(false);
      releaseCommand.countDown();
      GenericTestUtils.waitFor(() -> !subject.isRunning(), 10, 5_000);

      assertThat(actionTimerMap(subject,
          "lastStartCommandTimeByContainer")).isEmpty();
    } finally {
      releaseCommand.countDown();
      subject.stop();
    }
  }

  @Test
  void readinessTransitionsClearAllActionTimers() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(false, true);
    when(context.isInSafeMode()).thenReturn(false);
    SCMDRReplicationManager subject = newManager(config, null,
        (target, command) -> { }, null, null, null, context);
    List<String> timerMapNames = Arrays.asList(
        "lastPromotionCommandTimeByContainer",
        "lastStartCommandTimeByContainer",
        "lastReassignmentTimeByContainer",
        "missingProgressStartTimeByContainer");
    timerMapNames.forEach(name -> actionTimerMap(subject, name).put(1L, 1L));

    subject.notifyStatusChanged();

    timerMapNames.forEach(name -> assertThat(actionTimerMap(subject, name))
        .isEmpty());
    timerMapNames.forEach(name -> actionTimerMap(subject, name).put(2L, 2L));

    try {
      subject.notifyStatusChanged();

      timerMapNames.forEach(name -> assertThat(actionTimerMap(subject, name))
          .isEmpty());
    } finally {
      subject.stop();
    }
  }

  @Test
  void deletedAssignmentIgnoresLateProgressForSameEpoch() throws Exception {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    SCMDRStateManager stateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationManager subject = newManager(config, null,
            new RecordingCommandSink(), null, stateManager, null);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTED)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleProgressReport(target,
        report(1L, 9L, 7L, 7L, 1000L, source, target,
            Status.STREAMING),
        1100L)).isTrue();
    assertThat(getProgress(subject, 1L)).isNotNull();

    stateManager.deleteState(
        HddsProtos.ContainerID.newBuilder().setId(1L).build(), 9L);
    assertThat(subject.handleProgressReport(target,
        report(1L, 9L, 7L, 7L, 2000L, source, target, Status.STREAMING),
        2100L)).isFalse();

    assertThat(getProgress(subject, 1L)).isNull();
  }

  @Test
  void disabledContainerReportsDoNotAdvanceLifecycleOrSendCleanup() {
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager subject = newManager(config(), null, sink);
    DatanodeDetails source = sourceDn("dc1");
    DatanodeDetails target = targetDn("dc2");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTED)
        .build();
    recordAssignment(subject, assignment);

    assertThat(subject.handleContainerReplicaReport(target,
        container(1L, HddsProtos.LifeCycleState.CLOSED),
        normalReplica(1L, 7L, ContainerReplicaProto.State.CLOSED)))
        .isFalse();

    assertThat(subject.getAssignment(1L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
    assertThat(sink.commands()).isEmpty();
  }

  @Test
  void disabledCleanupDoesNotDeletePromotedAssignments() {
    TestSCMDRReplicationConfig config = config();
    config.setPromotedAssignmentRetention(Duration.ZERO);
    SCMDRStateManager stateManager = mock(SCMDRStateManager.class);
    SCMDRReplicationManager subject = newManager(config, null,
            new RecordingCommandSink(), null, stateManager, null);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(9L)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(State.PROMOTED)
        .setPreviousState(State.PROMOTING)
        .setCreatedTime(1000L)
        .setStateEnterTime(1000L)
        .setUpdatedTime(1000L)
        .build();
    when(stateManager.getAssignments()).thenReturn(
        Collections.singletonList(assignment));

    subject.reconcileAssignments(1000L);

    verifyNoInteractions(stateManager);
  }

  private static TestSCMDRReplicationConfig config() {
    TestSCMDRReplicationConfig config = new TestSCMDRReplicationConfig();
    config.setProgressCheckpointInterval(Duration.ofSeconds(30));
    config.setTargetUnresponsiveTimeout(Duration.ofSeconds(10));
    config.setRpoWarningThreshold(Duration.ofSeconds(90));
    config.setRpoCriticalThreshold(Duration.ofSeconds(120));
    config.setWaitAfterSafeModeExit(Duration.ZERO);
    return config;
  }

  private static TestSCMDRReplicationConfig readVisibilityConfig() {
    TestSCMDRReplicationConfig config = config();
    config.setEnabled(true);
    return config;
  }

  private static void setNonZeroDrWorkloadMetrics(SCMDRMetrics metrics) {
    metrics.setMetrics(120_000L, 1, 2, 3, 4, 5);
    metrics.setAbnormalStatus(6, 7);
    metrics.setLifecycleStatus(8, 9, 10, 11, 12);
    metrics.setReassignmentBlockedStatus(13, 14);
    metrics.setMissingSourceContainerAssignmentCount(15);
  }

  private static void assertDrWorkloadMetricsCleared(SCMDRMetrics metrics) {
    assertThat(metrics.getMaxRpoLagMillis()).isZero();
    assertThat(metrics.getWarningContainerCount()).isZero();
    assertThat(metrics.getCriticalContainerCount()).isZero();
    assertThat(metrics.getProtectedOpenContainerCount()).isZero();
    assertThat(metrics.getPromotionPendingCount()).isZero();
    assertThat(metrics.getDeletionPendingCount()).isZero();
    assertThat(metrics.getUnknownRpoContainerCount()).isZero();
    assertThat(metrics.getMissingProgressContainerCount()).isZero();
    assertThat(metrics.getOpenAssignmentCount()).isZero();
    assertThat(metrics.getClosedCatchingUpAssignmentCount()).isZero();
    assertThat(metrics.getPromotingAssignmentCount()).isZero();
    assertThat(metrics.getPromotedAssignmentCount()).isZero();
    assertThat(metrics.getFallbackCopyPendingAssignmentCount()).isZero();
    assertThat(metrics.getReassignmentBlockedNoCleanTargetCount()).isZero();
    assertThat(metrics.getReassignmentBlockedMaxAttemptsCount()).isZero();
    assertThat(metrics.getMissingSourceContainerAssignmentCount()).isZero();
  }

  private static final class TestSCMDRReplicationConfig
      extends SCMDRReplicationConfig {
    private boolean enabled;

    private boolean isEnabled() {
      return enabled;
    }

    private void setEnabled(boolean enabled) {
      this.enabled = enabled;
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static SCMDRReplicationAssignment assignment(long containerID,
      long assignmentEpoch, List<DatanodeDetails> sourceDns,
      DatanodeDetails targetDn, String sourceDataCenter,
      String targetDataCenter, long sourceBlockCommitSequenceId,
      SCMDRReplicationAssignment.State state) {
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setSourceDns(sourceDns)
        .setTargetDn(targetDn)
        .setSourceDataCenter(sourceDataCenter)
        .setTargetDataCenter(targetDataCenter)
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setState(state)
        .setPreviousState(state)
        .build();
  }

  private static void recordAssignmentInStateManager(
      SCMDRStateManager stateManager,
      SCMDRReplicationAssignment assignment) throws IOException {
    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.putAssignmentIfAbsent(assignment.toProtobuf());
    if (stored == null) {
      throw new AssertionError("Assignment already exists for container " +
          assignment.getContainerID());
    }
  }

  private static SCMContext safeModeContext() {
    SCMContext context = mock(SCMContext.class);
    when(context.isLeaderReady()).thenReturn(true);
    when(context.isInSafeMode()).thenReturn(true);
    return context;
  }

  private static NodeManager nodeManagerWithPendingContainerTracker(DatanodeDetails datanode) {
    NodeManager nodeManager = nodeManagerForReadVisibility(datanode, NodeStatus.inServiceHealthy());
    DatanodeInfo datanodeInfo = nodeManager.getNode(datanode.getID());
    datanodeInfo.updateStorageReports(Collections.singletonList(HddsTestUtils.createStorageReport(
        datanode.getID(), "ssd", SCM_CONTAINER_SIZE, 0L, SCM_CONTAINER_SIZE, HddsProtos.StorageTypeProto.DISK)));
    PendingContainerTracker tracker = new PendingContainerTracker(
        SCM_CONTAINER_SIZE, HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT, null);
    when(nodeManager.checkSpaceAndRecordAllocation(any(), any())).thenAnswer(invocation ->
        tracker.checkSpaceAndRecordAllocation(invocation.getArgument(0), invocation.getArgument(1)));
    doAnswer(invocation -> {
      tracker.recordAllocation(invocation.getArgument(0), invocation.getArgument(1));
      return null;
    }).when(nodeManager).recordAllocationForDatanode(any(), any());
    doAnswer(invocation -> {
      DatanodeInfo target = invocation.getArgument(0);
      tracker.removePendingAllocation(target.getPendingContainerAllocations(), invocation.getArgument(1));
      return null;
    }).when(nodeManager).removePendingAllocationForDatanode(any(), any());
    when(nodeManager.hasAvailableSpace(any())).thenAnswer(invocation ->
        tracker.hasAvailableSpace(invocation.getArgument(0)));
    return nodeManager;
  }

  private static NodeManager nodeManagerWithSpace() {
    return mock(NodeManager.class, invocation -> {
      if (invocation.getMethod().getName().equals("getNode")) {
        DatanodeInfo node = mock(DatanodeInfo.class);
        when(node.getID()).thenReturn(invocation.getArgument(0, DatanodeID.class));
        return node;
      }
      if (invocation.getMethod().getName().equals("checkSpaceAndRecordAllocation")) {
        return true;
      }
      return RETURNS_DEFAULTS.answer(invocation);
    });
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config) {
    return newManager(config, null, (target, command) -> { });
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink) {
    return newManager(config, placementPolicy, commandSink, null);
  }

  private static SCMDRReplicationManager newManagerWithNodeManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink,
      NodeManager nodeManager) {
    return newManager(config, placementPolicy, commandSink, nodeManager,
        testContainerManager());
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink,
      NodeManager nodeManager, ContainerManager containerManager) {
    return newManager(config, placementPolicy, commandSink, null, null, null,
        null, Clock.systemUTC(), false, nodeManager, containerManager);
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics) {
    return newManager(config, placementPolicy, commandSink, metrics, null,
        null);
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider) {
    return newManager(config, placementPolicy, commandSink, metrics,
        stateManager, epochProvider, null);
  }

  private static SCMDRReplicationManager newRunningManagerWithoutReissue(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider) {
    SCMDRReplicationManager manager;
    try {
      manager = new SCMDRReplicationManager(config,
          placementPolicySupportingDR(placementPolicy),
          commandSink, metrics == null ? mock(SCMDRMetrics.class) : metrics,
          stateManager == null ?
              SCMDRStateManagerTestUtil.newInMemoryStateManager() : stateManager,
          epochProvider == null ? () -> 1L : epochProvider,
          SCMContext.emptyContext(), Clock.systemUTC(), nodeManagerWithSpace(),
          testContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), 1024L,
          new TestStatefulServiceStateManager(isEnabled(config)));
    } catch (IOException e) {
      throw new AssertionError(e);
    }
    setField(manager, "serviceStatus", SCMService.ServiceStatus.RUNNING);
    setField(manager, "persistedAssignmentsReissued", true);
    setField(manager, "persistedAssignmentsReissuePending", false);
    return manager;
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider,
      SCMContext scmContext) {
    return newManager(config, placementPolicy, commandSink, metrics,
        stateManager, epochProvider, scmContext, Clock.systemUTC());
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider,
      SCMContext scmContext, Clock clock) {
    return newManager(config, placementPolicy, commandSink, metrics,
        stateManager, epochProvider, scmContext, clock, false);
  }

  private static SCMDRReplicationManager newManagerWithAssignmentsReissue(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider,
      SCMContext scmContext) {
    return newManagerWithAssignmentsReissue(config, placementPolicy,
        commandSink, metrics, stateManager, epochProvider, scmContext,
        Clock.systemUTC());
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static SCMDRReplicationManager newManagerWithAssignmentsReissue(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider,
      SCMContext scmContext, Clock clock) {
    return newManager(config, placementPolicy, commandSink, metrics,
        stateManager, epochProvider, scmContext, clock, true);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider,
      SCMContext scmContext, Clock clock, boolean reissueAssignments) {
    return newManager(config, placementPolicy, commandSink, metrics,
        stateManager, epochProvider, scmContext, clock, reissueAssignments,
        nodeManagerWithSpace(), testContainerManager());
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, SCMDRMetrics metrics,
      SCMDRStateManager stateManager,
      SCMDRReplicationManager.EpochProvider epochProvider,
      SCMContext scmContext, Clock clock, boolean reissueAssignments,
      NodeManager nodeManager, ContainerManager containerManager) {
    SCMContext context = scmContext == null ? SCMContext.emptyContext() :
        scmContext;
    SCMDRPlacementPolicy effectivePlacementPolicy =
        placementPolicySupportingDR(placementPolicy);
    SCMDRMetrics effectiveMetrics = metrics == null ?
        mock(SCMDRMetrics.class) : metrics;
    SCMDRStateManager effectiveStateManager = stateManager == null ?
        SCMDRStateManagerTestUtil.newInMemoryStateManager() : stateManager;
    SCMDRReplicationManager.EpochProvider effectiveEpochProvider =
        epochProvider == null ? () -> 1L : epochProvider;
    NodeManager effectiveNodeManager = nodeManager == null ?
        nodeManagerWithSpace() : nodeManager;
    ContainerManager effectiveContainerManager = containerManager == null ?
        testContainerManager() : containerManager;
    SCMDRReplicationManager manager;
    try {
      manager = new SCMDRReplicationManager(config,
          effectivePlacementPolicy, commandSink, effectiveMetrics,
          effectiveStateManager, effectiveEpochProvider, context, clock,
          effectiveNodeManager, effectiveContainerManager, new ContainerReplicaPendingOps(Clock.systemUTC(), null),
          SCM_CONTAINER_SIZE,
          new TestStatefulServiceStateManager(isEnabled(config)));
    } catch (IOException e) {
      throw new AssertionError(e);
    }
    if (isEnabled(config) && !context.isInSafeMode()) {
      setField(manager, "lastTimeToBeReadyInMillis", clock.millis());
      setField(manager, "serviceStatus", SCMService.ServiceStatus.RUNNING);
      if (reissueAssignments) {
        manager.resumeAssignmentsReissue();
      }
    }
    if (!reissueAssignments) {
      manager.disableAssignmentsReissue();
    }
    return manager;
  }

  private static boolean isEnabled(SCMDRReplicationConfig config) {
    return config instanceof TestSCMDRReplicationConfig &&
        ((TestSCMDRReplicationConfig) config).isEnabled();
  }

  private static SCMDRPlacementPolicy placementPolicySupportingDR(
      SCMDRPlacementPolicy placementPolicy) {
    SCMDRPlacementPolicy effectivePlacementPolicy = placementPolicy == null ?
        mock(SCMDRPlacementPolicy.class) : placementPolicy;
    if (mockingDetails(effectivePlacementPolicy).isMock()) {
      when(effectivePlacementPolicy.supportDR()).thenReturn(true);
    }
    return effectivePlacementPolicy;
  }

  private static final class TestStatefulServiceStateManager
      implements StatefulServiceStateManager {
    private ByteString configuration;

    private TestStatefulServiceStateManager(boolean enabled) {
      if (enabled) {
        configuration = SCMDRReplicationConfigurationProto.newBuilder()
            .setEnabled(true)
            .build()
            .toByteString();
      }
    }

    @Override
    public void saveConfiguration(String serviceName, ByteString bytes) {
      configuration = bytes;
    }

    @Override
    public ByteString readConfiguration(String serviceName) {
      return configuration;
    }

    @Override
    public void deleteConfiguration(String serviceName) {
      configuration = null;
    }

    @Override
    public void reinitialize(Table<String, ByteString> statefulServiceConfig) {
      configuration = null;
    }
  }

  private static void setField(Object target, String fieldName, Object value) {
    try {
      Field field = target.getClass().getDeclaredField(fieldName);
      field.setAccessible(true);
      field.set(target, value);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<Long, Long> actionTimerMap(
      SCMDRReplicationManager manager, String fieldName) {
    try {
      Field timersField = manager.getClass().getDeclaredField(
          "containerActionTimers");
      timersField.setAccessible(true);
      Object timers = timersField.get(manager);
      Field mapField = timers.getClass().getDeclaredField(fieldName);
      mapField.setAccessible(true);
      return (Map<Long, Long>) mapField.get(timers);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static boolean invokeDeleteAssignmentState(
      SCMDRReplicationManager manager,
      SCMDRReplicationAssignment assignment) {
    try {
      java.lang.reflect.Method method = manager.getClass().getDeclaredMethod(
          "deleteAssignmentState", SCMDRReplicationAssignment.class);
      method.setAccessible(true);
      return (boolean) method.invoke(manager, assignment);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static void setValidationSource(SCMDRReplicationManager manager,
      long containerID, DatanodeDetails source, long finalBcsId) {
    try {
      setField(manager, "containerManager", containerManagerFor(
          container(containerID, HddsProtos.LifeCycleState.CLOSED),
          replica(containerID, source, ContainerReplicaProto.State.CLOSED,
              finalBcsId)));
    } catch (ContainerNotFoundException e) {
      throw new AssertionError(e);
    }
  }

  private static void setFallbackSources(SCMDRReplicationManager manager, long containerID, long finalBcsId,
      DatanodeDetails... sources) throws Exception {
    ContainerInfo container = new ContainerInfo.Builder().setContainerID(containerID).setState(LifeCycleState.CLOSED)
        .setReplicationConfig(RatisReplicationConfig.getInstance(THREE)).setSequenceId(finalBcsId).build();
    ContainerReplica[] replicas = Arrays.stream(sources)
        .map(source -> replica(containerID, source, ContainerReplicaProto.State.CLOSED, finalBcsId))
        .toArray(ContainerReplica[]::new);
    setField(manager, "containerManager", containerManagerFor(container, replicas));
    Field nodeManagerField = SCMDRReplicationManager.class.getDeclaredField("nodeManager");
    nodeManagerField.setAccessible(true);
    NodeManager nodeManager = (NodeManager)nodeManagerField.get(manager);
    Field placementPolicyField = SCMDRReplicationManager.class.getDeclaredField("placementPolicy");
    placementPolicyField.setAccessible(true);
    SCMDRPlacementPolicy placementPolicy = (SCMDRPlacementPolicy)placementPolicyField.get(manager);
    for (DatanodeDetails source : sources) {
      when(nodeManager.getNodeStatus(source)).thenReturn(NodeStatus.inServiceHealthy());
      if (mockingDetails(placementPolicy).isMock()) {
        when(placementPolicy.dataCenter(source)).thenReturn("dc1");
      }
    }
  }

  private static SCMDRPlacementPolicy placementSuccess(DatanodeDetails target) {
    return new SCMDRPlacementPolicy(null, chooserSuccess(target), null) {

      @Override
      public Result chooseTarget(List<DatanodeDetails> sourceDns,
          List<DatanodeDetails> candidateTargets, long dataSizeRequired) {
        return Result.success(target, "dc1", "dc2");
      }

      @Override
      public String dataCenter(DatanodeDetails datanode) {
        String location = datanode.getNetworkLocation();
        if (location == null || location.isEmpty() || "/".equals(location)) {
          return null;
        }
        String normalized = location.startsWith("/") ? location.substring(1) :
                location;
        int separator = normalized.indexOf('/');
        return separator >= 0 ? normalized.substring(0, separator) : normalized;
      }
    };
  }

  private static SCMDRPlacementPolicy placementFailure(String reason) {
    return new SCMDRPlacementPolicy(null, chooserSuccess(null), null) {
      @Override
      public Result chooseTarget(List<DatanodeDetails> sourceDns,
          List<DatanodeDetails> candidateTargets, long dataSizeRequired) {
        return Result.failure(reason);
      }

      @Override
      public Result chooseTarget(List<DatanodeDetails> sourceDns,
          List<DatanodeDetails> candidateTargets) {
        return Result.failure(reason);
      }
    };
  }

  private static DataRecoveryTargetChooser chooserSuccess(DatanodeDetails target) {
    return (usedNodes, excludedNodes,
        favoredNodes, nodesRequired, metadataSizeRequired, dataSizeRequired) -> Collections.singletonList(target);
  }

  private static DatanodeDetails sourceDn(String dc) {
    return MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/" + dc + "/rack1");
  }

  private static DatanodeDetails targetDn(String dc) {
    return MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/" + dc + "/rack1");
  }

  private static NodeManager nodeManagerWithTopology(
      DatanodeDetails... datanodes) {
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
    NetworkTopologyImpl topology =
        new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    for (DatanodeDetails datanode : datanodes) {
      topology.add(datanode);
    }
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getClusterNetworkTopologyMap()).thenReturn(topology);
    return nodeManager;
  }

  private static SCMDRReplicationAssignment recordOpenAssignment(
      SCMDRReplicationManager manager, long containerID, long epoch,
      long sourceBlockCommitSequenceId) {
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(epoch)
        .setSourceDns(Collections.singletonList(sourceDn("dc1")))
        .setTargetDn(targetDn("dc2"))
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(manager, assignment);
    return assignment;
  }

  private static DRContainerReplicationReportProto report(long containerID,
      long epoch, long durableBCSID, long sourceBCSID,
      long latestSourcePutBlockTime) {
    return report(containerID, epoch, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime, DRContainerReplicationReportProto.Status.STREAMING,
        "");
  }

  private static DRContainerReplicationReportProto withReportTime(
      DRContainerReplicationReportProto report, long reportTime) {
    return report.toBuilder().setReportTime(reportTime).build();
  }

  private static DRContainerReplicationReportProto report(
      SCMDRReplicationAssignment assignment, long durableBCSID,
      long sourceBCSID, long latestSourcePutBlockTime) {
    return report(assignment, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime,
        DRContainerReplicationReportProto.Status.STREAMING, "");
  }

  private static DRContainerReplicationReportProto report(long containerID,
      long epoch, long durableBCSID, long sourceBCSID,
      long latestSourcePutBlockTime,
      DRContainerReplicationReportProto.Status status, String failureCode) {
    return report(containerID, epoch, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime, latestSourcePutBlockTime, status,
        failureCode);
  }

  private static DRContainerReplicationReportProto report(
      SCMDRReplicationAssignment assignment, long durableBCSID,
      long sourceBCSID, long latestSourcePutBlockTime,
      DRContainerReplicationReportProto.Status status, String failureCode) {
    return report(assignment, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime, latestSourcePutBlockTime, status,
        failureCode);
  }

  private static DRContainerReplicationReportProto report(
      SCMDRReplicationAssignment assignment, long durableBCSID,
      long sourceBCSID, long latestSourcePutBlockTime,
      long oldestUnrecoveredPutBlockTime) {
    return report(assignment, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime, oldestUnrecoveredPutBlockTime,
        DRContainerReplicationReportProto.Status.STREAMING, "");
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static DRContainerReplicationReportProto report(long containerID,
      long epoch, long durableBCSID, long sourceBCSID,
      long latestSourcePutBlockTime, long oldestUnrecoveredPutBlockTime,
      DRContainerReplicationReportProto.Status status, String failureCode) {
    DRContainerReplicationReportProto.Builder builder =
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(containerID)
            .setSource(MockDatanodeDetails.randomDatanodeDetails()
                .getProtoBufMessage())
            .setTarget(MockDatanodeDetails.randomDatanodeDetails()
                .getProtoBufMessage())
            .setAssignmentEpoch(epoch)
            .setDurableBlockCommitSequenceId(durableBCSID)
            .setSourceBlockCommitSequenceId(sourceBCSID)
            .setLatestSourcePutBlockTime(latestSourcePutBlockTime)
            .setOldestUnrecoveredPutBlockTime(oldestUnrecoveredPutBlockTime)
            .setReportTime(latestSourcePutBlockTime + 1)
            .setStatus(status);
    if (!StringUtils.isEmpty(failureCode)) {
      builder.setFailureCode(failureCode);
    }
    return builder.build();
  }

  private static DRContainerReplicationReportProto report(
      SCMDRReplicationAssignment assignment, long durableBCSID,
      long sourceBCSID, long latestSourcePutBlockTime,
      long oldestUnrecoveredPutBlockTime,
      DRContainerReplicationReportProto.Status status, String failureCode) {
    return report(assignment.getContainerID(), assignment.getAssignmentEpoch(),
        durableBCSID, sourceBCSID, latestSourcePutBlockTime,
        oldestUnrecoveredPutBlockTime, assignment.getSourceDns().get(0),
        assignment.getTargetDn(), status, failureCode);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static DRContainerReplicationReportProto report(long containerID,
      long epoch, long durableBCSID, long sourceBCSID,
      long latestSourcePutBlockTime, DatanodeDetails source,
      DatanodeDetails target, DRContainerReplicationReportProto.Status status) {
    return report(containerID, epoch, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime, latestSourcePutBlockTime, source, target,
        status, "");
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static DRContainerReplicationReportProto report(long containerID,
      long epoch, long durableBCSID, long sourceBCSID,
      long latestSourcePutBlockTime, long oldestUnrecoveredPutBlockTime,
      DatanodeDetails source, DatanodeDetails target,
      DRContainerReplicationReportProto.Status status, String failureCode) {
    DRContainerReplicationReportProto.Builder builder =
        report(containerID, epoch, durableBCSID, sourceBCSID,
            latestSourcePutBlockTime, oldestUnrecoveredPutBlockTime, status,
            failureCode).toBuilder()
            .setSource(source.getProtoBufMessage())
            .setTarget(target.getProtoBufMessage());
    return builder.build();
  }

  private static DRContainerReplicationReportProto validatedReport(
      SCMDRReplicationAssignment assignment, DatanodeDetails source,
      long reportTime) {
    return report(assignment, assignment.getSourceBlockCommitSequenceId(),
        assignment.getSourceBlockCommitSequenceId(), reportTime,
        DRContainerReplicationReportProto.Status.CHECKSUM_VALIDATED, "")
        .toBuilder()
        .setActiveSourceUuid(source.getUuidString())
        .build();
  }

  private static DRContainerReplicationReportProto checksumMismatchReport(
      SCMDRReplicationAssignment assignment, DatanodeDetails source,
      long reportTime) {
    return report(assignment, assignment.getSourceBlockCommitSequenceId(),
        assignment.getSourceBlockCommitSequenceId(), reportTime,
        DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH, "")
        .toBuilder()
        .setActiveSourceUuid(source.getUuidString())
        .build();
  }

  private static SCMDRProgressCheckpoint checkpoint(long containerID,
      long epoch, String targetUuid, long durableBcsId,
      DRContainerReplicationReportProto.Status status) {
    return checkpoint(containerID, epoch, targetUuid, durableBcsId, status,
        1_000L);
  }

  private static SCMDRProgressCheckpoint checkpoint(long containerID,
      long epoch, String targetUuid, long durableBcsId,
      DRContainerReplicationReportProto.Status status,
      long oldestUnrecoveredPutBlockTime) {
    return checkpoint(containerID, epoch, targetUuid, durableBcsId, 100L,
        status, oldestUnrecoveredPutBlockTime);
  }

  private static SCMDRProgressCheckpoint checkpoint(long containerID,
      long epoch, String targetUuid, long durableBcsId, long sourceBcsId,
      DRContainerReplicationReportProto.Status status) {
    return checkpoint(containerID, epoch, targetUuid, durableBcsId,
        sourceBcsId, status, 1_000L);
  }

  private static SCMDRProgressCheckpoint checkpoint(long containerID,
      long epoch, String targetUuid, long durableBcsId, long sourceBcsId,
      DRContainerReplicationReportProto.Status status,
      long oldestUnrecoveredPutBlockTime) {
    SCMDRProgressState progress = SCMDRProgressState.fromReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(containerID)
            .setSource(MockDatanodeDetails.randomDatanodeDetails()
                .getProtoBufMessage())
            .setTarget(MockDatanodeDetails.createDatanodeDetails(DatanodeID.fromUuidString(targetUuid))
                .getProtoBufMessage())
            .setAssignmentEpoch(epoch)
            .setDurableBlockCommitSequenceId(durableBcsId)
            .setSourceBlockCommitSequenceId(sourceBcsId)
            .setOldestUnrecoveredPutBlockTime(oldestUnrecoveredPutBlockTime)
            .setReportTime(2_000L)
            .setStatus(status)
            .build(), 0L);
    return SCMDRProgressCheckpoint.fromProgress(progress, 3_000L,
        4_000L);
  }

  private static SCMDRReplicationAssignment assignmentWithStateEnterTime(
      long containerID, long epoch, DatanodeDetails source,
      DatanodeDetails target, SCMDRReplicationAssignment.State state,
      long stateEnterTime) {
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(epoch)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(100L)
        .setState(state)
        .setPreviousState(State.PROMOTED)
        .setCreatedTime(1L)
        .setStateEnterTime(stateEnterTime)
        .setPreviousStateEnterTime(1L)
        .setUpdatedTime(stateEnterTime)
        .build();

  }

  private static SCMDRReplicationAssignment assignmentWithReassignmentCount(
      long containerID, long epoch, DatanodeDetails source,
      DatanodeDetails target, SCMDRReplicationAssignment.State state,
      int reassignmentCount) {
    return assignment(containerID, epoch, source, target, 100L, state,
        reassignmentCount);
  }

  private static SCMDRReplicationAssignment assignment(long containerID,
      long epoch, DatanodeDetails source, DatanodeDetails target,
      long sourceBlockCommitSequenceId,
      SCMDRReplicationAssignment.State state, int reassignmentCount) {
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(epoch)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setState(state)
        .setCreatedTime(1L)
        .setStateEnterTime(1L)
        .setPreviousState(state)
        .setPreviousStateEnterTime(1L)
        .setUpdatedTime(1L)
        .setReassignmentCount(reassignmentCount)
        .build();
  }

  private static SCMDRProgressState progress(long containerID, long epoch,
      long durableBlockCommitSequenceId, long sourceBlockCommitSequenceId,
      DatanodeDetails target) {
    return new SCMDRProgressState.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(epoch)
        .setTargetDatanodeUuid(target.getUuidString())
        .setDurableBlockCommitSequenceId(durableBlockCommitSequenceId)
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setLatestSourcePutBlockTime(1000L)
        .setOldestUnrecoveredPutBlockTime(0L)
        .setLastDurableUpdateTime(1000L)
        .setActiveSourceUuid("")
        .setLastFailedSourceUuid("")
        .setFailureCode("")
        .setBytesApplied(0L)
        .setBatchesApplied(0L)
        .setReportTime(1000L)
        .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
        .setMessage("")
        .setLastCheckpointTime(0L)
        .build();
  }

  private static SCMDRReplicationAssignment assignment(long containerID,
      DatanodeDetails source, DatanodeDetails target, State state) {
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(containerID)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(state)
        .setPreviousState(State.OPEN)
        .build();
  }

  private static ContainerInfo container(long containerID,
      HddsProtos.LifeCycleState state) {
    return container(containerID, state, THREE);
  }

  private static ContainerInfo container(long containerID,
      HddsProtos.LifeCycleState state,
      HddsProtos.ReplicationFactor replicationFactor) {
    return new ContainerInfo.Builder()
        .setContainerID(containerID)
        .setReplicationConfig(RatisReplicationConfig.getInstance(
            replicationFactor))
        .setState(state)
        .setSequenceId(7L)
        .setNumberOfKeys(1L)
        .setUsedBytes(1L)
        .setOwner("TEST")
        .build();
  }

  private static ContainerInfo drEnabledContainer(long containerID,
      HddsProtos.LifeCycleState state) {
    return new ContainerInfo.Builder()
        .setContainerID(containerID)
        .setReplicationConfig(RatisReplicationConfig.getInstance(THREE))
        .setState(state)
        .setSequenceId(7L)
        .setNumberOfKeys(1L)
        .setUsedBytes(1L)
        .setOwner("TEST")
        .setDrEnabled(true)
        .build();
  }

  private static ContainerInfo emptyClosedContainer(long containerID) {
    return new ContainerInfo.Builder()
        .setContainerID(containerID)
        .setReplicationConfig(RatisReplicationConfig.getInstance(THREE))
        .setState(HddsProtos.LifeCycleState.CLOSED)
        .setSequenceId(0L)
        .setNumberOfKeys(0L)
        .setUsedBytes(0L)
        .setOwner("TEST")
        .build();
  }

  private static ContainerReplica replica(DatanodeDetails datanode) {
    return replica(1L, datanode, ContainerReplicaProto.State.CLOSED, 7L);
  }

  private static ContainerReplica replica(DatanodeDetails datanode,
      ContainerReplicaProto.State state, long sequenceId) {
    return replica(1L, datanode, state, sequenceId);
  }

  private static ContainerReplica replica(long containerID,
      DatanodeDetails datanode, ContainerReplicaProto.State state,
      long sequenceId) {
    return ContainerReplica.newBuilder()
        .setContainerID(ContainerID.valueOf(containerID))
        .setContainerState(state)
        .setDatanodeDetails(datanode)
        .setOriginNodeId(datanode.getID())
        .setSequenceId(sequenceId)
        .setKeyCount(1L)
        .setBytesUsed(1L)
        .build();
  }

  private static ContainerReplica quasiClosedReplica(DatanodeDetails datanode) {
    return ContainerReplica.newBuilder()
        .setContainerID(ContainerID.valueOf(1L))
        .setContainerState(ContainerReplicaProto.State.QUASI_CLOSED)
        .setDatanodeDetails(datanode)
        .setOriginNodeId(datanode.getID())
        .setSequenceId(7L)
        .setKeyCount(1L)
        .setBytesUsed(1L)
        .build();
  }

  private static ContainerReplica emptyReplica(DatanodeDetails datanode) {
    return ContainerReplica.newBuilder()
        .setContainerID(ContainerID.valueOf(1L))
        .setContainerState(ContainerReplicaProto.State.CLOSED)
        .setDatanodeDetails(datanode)
        .setOriginNodeId(datanode.getID())
        .setSequenceId(0L)
        .setKeyCount(0L)
        .setBytesUsed(0L)
        .build();
  }

  private static NodeManager nodeManagerFor(DatanodeDetails... datanodes)
      throws Exception {
    NodeManager nodeManager = nodeManagerWithSpace();
    when(nodeManager.getNodes(NodeStatus.inServiceHealthy()))
        .thenReturn(Arrays.asList(datanodes));
    for (DatanodeDetails datanode : datanodes) {
      when(nodeManager.getNodeStatus(datanode))
          .thenReturn(NodeStatus.inServiceHealthy());
      when(nodeManager.getContainers(datanode)).thenReturn(Collections.emptySet());
    }
    return nodeManager;
  }

  private static NodeManager nodeManagerForReadVisibility(
      DatanodeDetails datanode, NodeStatus nodeStatus) {
    NodeManager nodeManager = nodeManagerWithSpace();
    DatanodeInfo datanodeInfo = new DatanodeInfo(datanode, nodeStatus,
        UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    when(nodeManager.getNode(datanode.getID())).thenReturn(datanodeInfo);
    return nodeManager;
  }

  private static NodeManager nodeManagerForReadVisibility(
      DatanodeDetails firstDatanode, NodeStatus firstNodeStatus,
      DatanodeDetails secondDatanode, NodeStatus secondNodeStatus) {
    NodeManager nodeManager = nodeManagerWithSpace();
    DatanodeInfo firstDatanodeInfo = new DatanodeInfo(firstDatanode,
        firstNodeStatus, UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    DatanodeInfo secondDatanodeInfo = new DatanodeInfo(secondDatanode,
        secondNodeStatus, UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    when(nodeManager.getNode(firstDatanode.getID())).thenReturn(firstDatanodeInfo);
    when(nodeManager.getNode(secondDatanode.getID())).thenReturn(secondDatanodeInfo);
    return nodeManager;
  }

  private static NodeManager nodeManagerForReadVisibility(
      DatanodeDetails firstDatanode, NodeStatus firstNodeStatus,
      DatanodeDetails secondDatanode, NodeStatus secondNodeStatus,
      DatanodeDetails thirdDatanode, NodeStatus thirdNodeStatus) {
    NodeManager nodeManager = nodeManagerForReadVisibility(firstDatanode,
        firstNodeStatus, secondDatanode, secondNodeStatus);
    DatanodeInfo thirdDatanodeInfo = new DatanodeInfo(thirdDatanode,
        thirdNodeStatus, UpgradeUtils.defaultVersionProto(), HddsTestUtils.ROLL_INTERVAL_MS_DEFAULT);
    when(nodeManager.getNode(thirdDatanode.getID())).thenReturn(thirdDatanodeInfo);
    return nodeManager;
  }

  private static NodeManager nodeManagerForSourceContainer(
      DatanodeDetails source, ContainerID containerID,
      DatanodeDetails... otherDatanodes) throws Exception {
    List<DatanodeDetails> datanodes = new ArrayList<>();
    datanodes.add(source);
    datanodes.addAll(Arrays.asList(otherDatanodes));
    NodeManager nodeManager = nodeManagerFor(
        datanodes.toArray(new DatanodeDetails[0]));
    when(nodeManager.getContainers(source))
        .thenReturn(Collections.singleton(containerID));
    return nodeManager;
  }

  private static ContainerManager containerManagerFor(ContainerInfo container,
      ContainerReplica... replicas) throws ContainerNotFoundException {
    ContainerManager containerManager = mock(ContainerManager.class);
    ContainerID id = container.containerID();
    when(containerManager.getContainer(id)).thenReturn(container);
    when(containerManager.getContainerReplicas(id))
        .thenReturn(new HashSet<>(Arrays.asList(replicas)));
    return containerManager;
  }

  private static ContainerManager testContainerManager() {
    try {
      ContainerManager containerManager = mock(ContainerManager.class);
      when(containerManager.getContainer(any(ContainerID.class))).thenThrow(new ContainerNotFoundException("missing"));
      doReturn(container(1L, HddsProtos.LifeCycleState.CLOSED))
          .when(containerManager).getContainer(ContainerID.valueOf(1L));
      when(containerManager.getContainerReplicas(ContainerID.valueOf(1L))).thenReturn(Collections.emptySet());
      return containerManager;
    } catch (ContainerNotFoundException e) {
      throw new AssertionError(e);
    }
  }

  private static ContainerManager missingContainerManagerFor(
      ContainerID containerID) throws ContainerNotFoundException {
    ContainerManager containerManager = mock(ContainerManager.class);
    when(containerManager.getContainer(containerID))
        .thenThrow(new ContainerNotFoundException(containerID.toString()));
    return containerManager;
  }

  private static Pipeline pipeline(DatanodeDetails... sources) {
    return Pipeline.newBuilder()
        .setId(PipelineID.randomId())
        .setState(Pipeline.PipelineState.OPEN)
        .setReplicationConfig(RatisReplicationConfig.getInstance(THREE))
        .setNodes(Arrays.asList(sources))
        .build();
  }

  private static ContainerReplicaProto drReplica(long containerID,
      long durableBCSID, ContainerReplicaProto.State state) {
    return drReplica(containerID, durableBCSID, state, 0L);
  }

  private static ContainerReplicaProto drReplica(long containerID,
      long durableBCSID, ContainerReplicaProto.State state,
      long drAssignmentEpoch) {
    ContainerReplicaProto.Builder builder = ContainerReplicaProto.newBuilder()
        .setContainerID(containerID)
        .setState(state)
        .setBlockCommitSequenceId(durableBCSID)
        .setIsDRReplica(true)
        .setReplicaIndex(0)
        .setOriginNodeId(UUID.randomUUID().toString());
    if (drAssignmentEpoch != 0L) {
      builder.setDrAssignmentEpoch(drAssignmentEpoch);
    }
    return builder.build();
  }

  private static ContainerReplicaProto normalReplica(long containerID,
      long bcsId, ContainerReplicaProto.State state) {
    return normalReplica(containerID, bcsId, state, 0L);
  }

  private static ContainerReplicaProto normalReplica(long containerID,
      long bcsId, ContainerReplicaProto.State state, long drAssignmentEpoch) {
    ContainerReplicaProto.Builder builder = ContainerReplicaProto.newBuilder()
        .setContainerID(containerID)
        .setState(state)
        .setBlockCommitSequenceId(bcsId)
        .setIsDRReplica(false)
        .setReplicaIndex(0)
        .setOriginNodeId(UUID.randomUUID().toString());
    if (drAssignmentEpoch != 0L) {
      builder.setDrAssignmentEpoch(drAssignmentEpoch);
    }
    return builder.build();
  }

  private static final class RecordingCommandSink
      implements SCMDRReplicationManager.CommandSink {
    private final List<SCMCommand<?>> commands = new ArrayList<>();
    private final List<DatanodeDetails> targets = new ArrayList<>();
    private final List<FullCopy> fullCopies = new ArrayList<>();

    @Override
    public void sendReplicateContainerCommand(ContainerInfo container, List<DatanodeDetails> sources,
        DatanodeDetails target) {
      fullCopies.add(new FullCopy(container.getContainerID(), sources, target));
    }

    /** @return the full copies pushed to the DR targets after their partial DR replicas were removed. */
    private List<FullCopy> fullCopies() {
      return fullCopies;
    }

    private List<DatanodeDetails> fullCopyTargets() {
      List<DatanodeDetails> fullCopyTargets = new ArrayList<>();
      for (FullCopy fullCopy : fullCopies) {
        fullCopyTargets.add(fullCopy.getTarget());
      }
      return fullCopyTargets;
    }

    @Override
    public void send(DatanodeDetails target, SCMCommand<?> command) {
      targets.add(target);
      commands.add(command);
    }

    private List<SCMCommand<?>> commands() {
      return commands;
    }

    @SuppressWarnings("checkstyle:HiddenField")
    private List<DRStartTargetContainerReplicationCommand> startTargetReplicationCommands() {
      List<DRStartTargetContainerReplicationCommand> targets =
          new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DRStartTargetContainerReplicationCommand) {
          targets.add((DRStartTargetContainerReplicationCommand)command);
        }
      }
      return targets;
    }

    private List<CloseContainerCommand> closeCommands() {
      List<CloseContainerCommand> closeCommands = new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof CloseContainerCommand) {
          closeCommands.add((CloseContainerCommand)command);
        }
      }
      return closeCommands;
    }

    private List<DRPromoteTargetContainerCommand> drPromoteCommands() {
      List<DRPromoteTargetContainerCommand> promoteCommands =
          new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DRPromoteTargetContainerCommand) {
          promoteCommands.add((DRPromoteTargetContainerCommand)command);
        }
      }
      return promoteCommands;
    }

    private List<DRValidateTargetContainerCommand> drValidationCommands() {
      List<DRValidateTargetContainerCommand> validationCommands =
          new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DRValidateTargetContainerCommand) {
          validationCommands.add((DRValidateTargetContainerCommand)command);
        }
      }
      return validationCommands;
    }

    private List<ReplicateContainerCommand> replicateCommands() {
      List<ReplicateContainerCommand> replicateCommands =
          new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof ReplicateContainerCommand) {
          replicateCommands.add((ReplicateContainerCommand)command);
        }
      }
      return replicateCommands;
    }

    private List<DatanodeDetails> replicateTargets() {
      List<DatanodeDetails> replicateTargets = new ArrayList<>();
      for (int i = 0; i < commands.size(); i++) {
        if (commands.get(i) instanceof ReplicateContainerCommand) {
          replicateTargets.add(targets.get(i));
        }
      }
      return replicateTargets;
    }

    private List<DeleteContainerCommand> deleteCommands() {
      List<DeleteContainerCommand> deleteCommands = new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DeleteContainerCommand) {
          deleteCommands.add((DeleteContainerCommand)command);
        }
      }
      return deleteCommands;
    }

    private List<DRCleanupStaleTargetContainerCommand> targetCleanupCommands() {
      List<DRCleanupStaleTargetContainerCommand> cleanupCommands = new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DRCleanupStaleTargetContainerCommand) {
          cleanupCommands.add((DRCleanupStaleTargetContainerCommand)command);
        }
      }
      return cleanupCommands;
    }

    private List<DatanodeDetails> targetCleanupDatanodes() {
      List<DatanodeDetails> cleanupTargets = new ArrayList<>();
      for (int i = 0; i < commands.size(); i++) {
        if (commands.get(i) instanceof DRCleanupStaleTargetContainerCommand) {
          cleanupTargets.add(targets.get(i));
        }
      }
      return cleanupTargets;
    }

    /** Fallback drops the partial DR replica with a stale target cleanup command. */
    private List<DRCleanupStaleTargetContainerCommand> fallbackCopyCommands() {
      return targetCleanupCommands();
    }

    private List<DatanodeDetails> fallbackCopyTargets() {
      List<DatanodeDetails> copyTargets = new ArrayList<>();
      for (int i = 0; i < commands.size(); i++) {
        if (commands.get(i) instanceof DRCleanupStaleTargetContainerCommand) {
          copyTargets.add(targets.get(i));
        }
      }
      return copyTargets;
    }

    private List<DRCleanupSourceDeltasCommand> sourceCleanupCommands() {
      List<DRCleanupSourceDeltasCommand> cleanupCommands = new ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DRCleanupSourceDeltasCommand) {
          cleanupCommands.add((DRCleanupSourceDeltasCommand)command);
        }
      }
      return cleanupCommands;
    }

    private List<DatanodeDetails> sourceCleanupDatanodes() {
      List<DatanodeDetails> cleanupTargets = new ArrayList<>();
      for (int i = 0; i < commands.size(); i++) {
        if (commands.get(i) instanceof DRCleanupSourceDeltasCommand) {
          cleanupTargets.add(targets.get(i));
        }
      }
      return cleanupTargets;
    }
  }

  private static final class CapturingPlacementPolicy
      extends SCMDRPlacementPolicy {
    private final DatanodeDetails target;
    private long dataSizeRequired;
    private int invocations;

    @SuppressWarnings("checkstyle:HiddenField")
    private CapturingPlacementPolicy(DatanodeDetails target) {
      super(null, (usedNodes, excludedNodes, favoredNodes, nodesRequired,
          metadataSizeRequired, dataSizeRequired) ->
          Collections.singletonList(target), null);
      this.target = target;
    }

    @Override
    @SuppressWarnings("checkstyle:HiddenField")
    public Result chooseTarget(List<DatanodeDetails> sourceDns,
        List<DatanodeDetails> candidateTargets, long dataSizeRequired) {
      this.dataSizeRequired = dataSizeRequired;
      this.invocations++;
      return Result.success(target, "dc1", "dc2");
    }
  }

  /** A full copy of a container pushed from one of the sources to the target. */
  private static final class FullCopy {
    private final long containerID;
    private final List<DatanodeDetails> sourceDatanodes;
    private final DatanodeDetails target;

    private FullCopy(long containerID, List<DatanodeDetails> sourceDatanodes, DatanodeDetails target) {
      this.containerID = containerID;
      this.sourceDatanodes = new ArrayList<>(sourceDatanodes);
      this.target = target;
    }

    private long getContainerID() {
      return containerID;
    }

    private List<DatanodeDetails> getSourceDatanodes() {
      return sourceDatanodes;
    }

    private DatanodeDetails getTarget() {
      return target;
    }
  }
}
