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

package org.apache.hadoop.ozone.container.dr;

import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getDrReplicaReport;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getProgress;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getReport;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getRpoState;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.isReadyForPromotion;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.markPromoted;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.markPromotionInProgress;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.markSourceContainerClosed;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.recordAssignment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DatanodeBlockID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRMetrics;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRPlacementPolicy;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment.State;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationConfig;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManager;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReport;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRStateManagerTestUtil;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaPendingOps;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.ozone.protocol.commands.ReplicateContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.junit.jupiter.api.Test;

/**
 * Cross-component DR control-flow coverage that does not require a running
 * MiniOzoneCluster client write path.
 */
class TestCrossDcDRReplicationControlFlow {

  @Test
  void targetDownDoesNotBlockLocalCommitAndOnlyRaisesRpoAlert() {
    SCMDRReplicationManager scm = newManager(config());
    long now = 1_000_000L;
    DatanodeDetails source = dn("dc0");
    DatanodeDetails target = dn("dc1");
    SCMDRReplicationAssignment assignment = assignment(1L, 1L, source,
        target, 10L);
    recordAssignment(scm, assignment);

    assertThat(scm.handleProgressReport(target,
        report(assignment, 0L, 10L,
            now - Duration.ofSeconds(121).toMillis()), now)).isTrue();
    AtomicBoolean localPutBlockCommitted = new AtomicBoolean();
    successfulLocalPutBlock(localPutBlockCommitted);

    SCMDRReport status = getReport(scm, 5, now);
    assertThat(localPutBlockCommitted).isTrue();
    assertThat(status.getCriticalCount()).isEqualTo(1);
    assertThat(status.getTopLaggingContainers()).singleElement()
        .satisfies(entry -> {
          assertThat(entry.getContainerID()).isEqualTo(1L);
          assertThat(entry.getDurableBlockCommitSequenceId()).isEqualTo(0L);
          assertThat(entry.getSourceBlockCommitSequenceId()).isEqualTo(10L);
          assertThat(entry.getRpoState())
              .isEqualTo(SCMDRReplicationManager.RPOState.CRITICAL);
        });
  }

  @Test
  void targetPullCatchUpRequiresValidationBeforePromotion() {
    DatanodeDetails source = dn("dc0");
    DatanodeDetails target = dn("dc1");
    SCMDRReplicationManager scm = newManager(config());
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(2L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc0")
        .setTargetDataCenter("dc1")
        .setSourceBlockCommitSequenceId(0L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(scm, assignment);
    markSourceContainerClosed(scm, 2L, 2L);

    ContainerDRApplyManager applyManager = new TestApplyManager();
    QueueingPuller puller = new QueueingPuller(
        response(2L, delta(2L, 1L, 1000L), delta(2L, 2L, 2000L)));
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(2L, source, target, 1L);
    ContainerDRTargetTask task = new ContainerDRTargetTask(command,
        applyManager, puller, scmReporter(scm));
    puller.setTask(task);

    assertThat(isReadyForPromotion(scm, 2L)).isFalse();

    task.run();

    assertThat(applyManager.getDurableBlockCommitSequenceId()).isEqualTo(2L);
    assertThat(scm.getAssignment(2L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(isReadyForPromotion(scm, 2L)).isTrue();

    markPromotionInProgress(scm, 2L);

    assertThat(scm.getAssignment(2L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    markPromoted(scm, 2L);

    assertThat(scm.getAssignment(2L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
  }

  @Test
  void slowTargetStreamDoesNotWaitInLocalPutBlockPath() throws Exception {
    CountDownLatch pullStarted = new CountDownLatch(1);
    CountDownLatch releasePull = new CountDownLatch(1);
    ContainerDRDeltaPuller blockedPuller = (command, watermark) -> {
      pullStarted.countDown();
      try {
        releasePull.await(5, TimeUnit.SECONDS);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new IOException(ex);
      }
      return noNewDeltas(command.getContainerID(), watermark);
    };
    ContainerDRTargetTask task = new ContainerDRTargetTask(
        command(4L), new TestApplyManager(), blockedPuller,
        ContainerDRProgressReporter.noop());
    Thread streamThread = new Thread(task, "dr-target-stream-test");
    streamThread.start();
    try {
      assertThat(pullStarted.await(5, TimeUnit.SECONDS)).isTrue();

      AtomicBoolean localPutBlockCommitted = new AtomicBoolean();
      long start = System.nanoTime();
      successfulLocalPutBlock(localPutBlockCommitted);
      long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(
          System.nanoTime() - start);

      assertThat(localPutBlockCommitted).isTrue();
      assertThat(elapsedMillis).isLessThan(100L);
    } finally {
      task.cancel();
      releasePull.countDown();
      streamThread.join(TimeUnit.SECONDS.toMillis(5));
    }
    assertThat(task.getState()).isEqualTo(ContainerDRTargetTask.State.CANCELLED);
  }

  @Test
  void rpoBreachUsesOldestUnrecoveredPutBlockTime() {
    SCMDRReplicationManager scm = newManager(config());
    long now = 1_000_000L;
    DatanodeDetails source = dn("dc0");
    DatanodeDetails target = dn("dc1");
    SCMDRReplicationAssignment assignment = assignment(11L, 1L, source,
        target, 10L);
    recordAssignment(scm, assignment);

    assertThat(scm.handleProgressReport(target,
        report(assignment, 7L, 10L,
            now - Duration.ofSeconds(1).toMillis(),
            now - Duration.ofSeconds(121).toMillis()), now)).isTrue();

    SCMDRReport status = getReport(scm, 1, now);

    assertThat(status.getCriticalCount()).isEqualTo(1);
    assertThat(status.getTopLaggingContainers()).singleElement()
        .satisfies(entry -> {
          assertThat(entry.getContainerID()).isEqualTo(11L);
          assertThat(entry.getOldestUnrecoveredPutBlockTime())
              .isEqualTo(now - Duration.ofSeconds(121).toMillis());
        });
  }

  @Test
  void emptyHeartbeatKeepsOpenStreamAlive() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    EmptyHeartbeatThenCancelPuller puller =
        new EmptyHeartbeatThenCancelPuller(2);
    ContainerDRTargetTask task = new ContainerDRTargetTask(command(12L),
        applyManager, puller, ContainerDRProgressReporter.noop());
    puller.setTask(task);

    task.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(task.getState()).isEqualTo(ContainerDRTargetTask.State.CANCELLED);
  }

  @Test
  void stalePrimarySourceFailsOverToSecondSourceForApply() {
    DatanodeDetails primary = dn("dc0");
    DatanodeDetails failover = dn("dc0");
    RecordingApplyManager applyManager = new RecordingApplyManager();
    FailoverSourcePuller puller = new FailoverSourcePuller(failover,
        response(13L, delta(13L, 6L, 1000L)));
    ContainerDRTargetTask task = new ContainerDRTargetTask(
        new DRStartTargetContainerReplicationCommand(13L,
            Arrays.asList(primary, failover), dn("dc1"), 1L),
        applyManager, puller, ContainerDRProgressReporter.noop());
    puller.setTask(task);

    task.run();

    assertThat(applyManager.lastSource).isEqualTo(failover);
    assertThat(applyManager.getDurableBlockCommitSequenceId())
        .isEqualTo(6L);
    assertThat(task.getState()).isEqualTo(ContainerDRTargetTask.State.CANCELLED);
  }

  @Test
  void drReplicaOpenReplicaIsRecoverableButHiddenFromNormalPlacement() {
    DatanodeDetails target = dn("dc1");
    SCMDRReplicationManager scm = newManager(config());

    scm.recordDrReplicaReport(target, drReplica(14L, 9L));

    assertThat(getDrReplicaReport(scm, 14L)
        .getDurableBlockCommitSequenceId())
        .isEqualTo(9L);
  }

  @Test
  void closedSourceWithEmptyTargetReportsFallbackAndSchedulesFullCopy() throws Exception {
    DatanodeDetails source = dn("dc0");
    DatanodeDetails target = dn("dc1");
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.dataCenter(source)).thenReturn("dc0");
    NodeManager nodeManager = mock(NodeManager.class);
    when(nodeManager.getNodeStatus(source)).thenReturn(NodeStatus.inServiceHealthy());
    ContainerManager containerManager = mock(ContainerManager.class);
    ContainerID containerID = ContainerID.valueOf(15L);
    when(containerManager.getContainer(containerID)).thenReturn(new ContainerInfo.Builder()
        .setContainerID(15L).setState(HddsProtos.LifeCycleState.CLOSED).setSequenceId(5L)
        .setReplicationConfig(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE)).build());
    when(containerManager.getContainerReplicas(containerID))
        .thenReturn(Collections.singleton(ContainerReplica.newBuilder()
        .setContainerID(containerID).setContainerState(ContainerReplicaProto.State.CLOSED)
        .setDatanodeDetails(source).setOriginNodeId(source.getID()).setSequenceId(5L).build()));
    SCMDRReplicationManager scm = newManager(config(), placementPolicy, sink, nodeManager, containerManager);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(15L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc0")
        .setTargetDataCenter("dc1")
        .setSourceBlockCommitSequenceId(5L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(scm, assignment);
    QueueingPuller puller = new QueueingPuller(closedSourceDeltaGap(15L, 5L));
    ContainerDRTargetTask task = new ContainerDRTargetTask(
        new DRStartTargetContainerReplicationCommand(15L, source, target, 1L),
        new TestApplyManager(), puller, scmReporter(scm));
    puller.setTask(task);

    task.run();

    assertThat(task.getState())
        .isEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
    assertThat(getProgress(scm, 15L).getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED);
    assertThat(getProgress(scm, 15L).getMessage())
        .isEqualTo("DELTA_GAP");
    assertThat(scm.getAssignment(15L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    // The target has no partial DR replica to drop, so SCM pushes a full copy from the closed source.
    assertThat(sink.partialReplicaDropCommands()).isEmpty();
    assertThat(sink.replicateCommands()).singleElement()
        .satisfies(command -> {
          assertThat(command.getContainerID()).isEqualTo(15L);
          assertThat(command.getTargetDatanode()).isEqualTo(target);
        });
    assertThat(sink.replicateCommandDatanodes()).containsExactly(source);
  }

  @Test
  void idleNoNewDeltasReportsCaughtUpRpoOkWithoutFallback() throws IOException {
    DatanodeDetails source = dn("dc0");
    DatanodeDetails target = dn("dc1");
    RecordingCommandSink sink = new RecordingCommandSink();
    SCMDRReplicationManager scm = newManager(config(),
        mock(SCMDRPlacementPolicy.class), sink);
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(16L)
        .setAssignmentEpoch(1L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc0")
        .setTargetDataCenter("dc1")
        .setSourceBlockCommitSequenceId(5L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(scm, assignment);
    QueueingPuller puller = new QueueingPuller(noNewDeltas(16L, 5L));
    ContainerDRApplyManager containerDRApplyManager = new TestApplyManager();
    containerDRApplyManager.apply(response(16L, delta(16L, 5L, 1000L)),
        null, Collections.emptyList(), 0L);
    ContainerDRTargetTask task = new ContainerDRTargetTask(
        new DRStartTargetContainerReplicationCommand(16L, source, target, 1L),
            containerDRApplyManager, puller, scmReporter(scm));
    puller.setTask(task);

    task.run();

    assertThat(getProgress(scm, 16L).getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.NO_NEW_DELTAS);
    assertThat(getRpoState(scm, 16L, TimeUnit.SECONDS.toMillis(1)))
        .isEqualTo(SCMDRReplicationManager.RPOState.OK);
    assertThat(scm.getAssignment(16L).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(sink.commandCount()).isZero();
  }

  private static void successfulLocalPutBlock(AtomicBoolean committed) {
    committed.set(true);
  }

  private static SCMDRReplicationConfig config() {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    config.setProgressCheckpointInterval(Duration.ofSeconds(30));
    config.setRpoWarningThreshold(Duration.ofSeconds(90));
    config.setRpoCriticalThreshold(Duration.ofSeconds(120));
    config.setWaitAfterSafeModeExit(Duration.ZERO);
    return config;
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config) {
    return newManager(config, mock(SCMDRPlacementPolicy.class),
        (target, command) -> { });
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink) {
    return newManager(config, placementPolicy, commandSink, mock(NodeManager.class), mock(ContainerManager.class));
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config, SCMDRPlacementPolicy placementPolicy,
      SCMDRReplicationManager.CommandSink commandSink, NodeManager nodeManager, ContainerManager containerManager) {
    when(placementPolicy.supportDR()).thenReturn(true);
    try {
      SCMDRReplicationManager manager = new SCMDRReplicationManager(config,
          placementPolicy, commandSink, mock(SCMDRMetrics.class),
          SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
          SCMContext.emptyContext(), Clock.systemUTC(),
          nodeManager, containerManager, new ContainerReplicaPendingOps(Clock.systemUTC(), null), 1024L);
      manager.setDrEnabled(true);
      manager.notifyStatusChanged();
      return manager;
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  private static ContainerDRProgressReporter scmReporter(
      SCMDRReplicationManager scm) {
    return (command, durableBlockCommitSequenceId,
        sourceBlockCommitSequenceId, latestSourcePutBlockTime,
            oldestUnrecoveredPutBlockTime, state, message) -> assertThat(
            scm.handleProgressReport(command.getTarget(),
            report(command.getContainerID(), command.getAssignmentEpoch(),
                durableBlockCommitSequenceId, sourceBlockCommitSequenceId,
                latestSourcePutBlockTime, oldestUnrecoveredPutBlockTime,
                command.getSource(), command.getTarget(), toProtoStatus(state),
                failureCode(state, message)),
            latestSourcePutBlockTime + 1)).isTrue();
  }

  private static DRStartTargetContainerReplicationCommand command(
      long containerID) {
    return new DRStartTargetContainerReplicationCommand(containerID, dn("dc0"),
        dn("dc1"), 1L);
  }

  private static DRContainerReplicationReportProto.Status toProtoStatus(
      ContainerDRTargetTask.State state) {
    switch (state) {
    case STREAMING:
      return DRContainerReplicationReportProto.Status.STREAMING;
    case NO_NEW_DELTAS:
      return DRContainerReplicationReportProto.Status.NO_NEW_DELTAS;
    case FALLBACK_REQUIRED:
      return DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED;
    case CAUGHT_UP_CLOSED:
      return DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED;
    case IDLE:
      return DRContainerReplicationReportProto.Status.CAUGHT_UP;
    case FAILED:
      return DRContainerReplicationReportProto.Status.FAILED;
    case CANCELLED:
    default:
      return DRContainerReplicationReportProto.Status.UNKNOWN;
    }
  }

  private static String failureCode(ContainerDRTargetTask.State state,
      String message) {
    if (message == null || message.isEmpty()) {
      return "";
    }
    if (state == ContainerDRTargetTask.State.FALLBACK_REQUIRED ||
        state == ContainerDRTargetTask.State.STREAMING) {
      return message;
    }
    return "";
  }

  private static DatanodeDetails dn(String dc) {
    DatanodeDetails datanode = MockDatanodeDetails.randomDatanodeDetails();
    datanode.setNetworkLocation("/" + dc + "/rack1");
    return datanode;
  }

  private static SCMDRReplicationAssignment assignment(long containerID,
      long epoch, DatanodeDetails source, DatanodeDetails target,
      long sourceBlockCommitSequenceId) {
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(epoch)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc0")
        .setTargetDataCenter("dc1")
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
  }

  private static DRContainerReplicationReportProto report(
      SCMDRReplicationAssignment assignment, long durableBCSID,
      long sourceBCSID, long latestSourcePutBlockTime) {
    return report(assignment, durableBCSID, sourceBCSID,
        latestSourcePutBlockTime, latestSourcePutBlockTime);
  }

  private static DRContainerReplicationReportProto report(
      SCMDRReplicationAssignment assignment, long durableBCSID,
      long sourceBCSID, long latestSourcePutBlockTime,
      long oldestUnrecoveredPutBlockTime) {
    return report(assignment.getContainerID(), assignment.getAssignmentEpoch(),
        durableBCSID, sourceBCSID, latestSourcePutBlockTime,
        oldestUnrecoveredPutBlockTime, assignment.getSourceDns().get(0),
        assignment.getTargetDn(), DRContainerReplicationReportProto.Status.STREAMING,
        "");
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private static DRContainerReplicationReportProto report(long containerID,
      long epoch, long durableBCSID, long sourceBCSID,
      long latestSourcePutBlockTime, long oldestUnrecoveredPutBlockTime,
      DatanodeDetails source, DatanodeDetails target,
      DRContainerReplicationReportProto.Status status, String failureCode) {
    DRContainerReplicationReportProto.Builder builder =
        DRContainerReplicationReportProto.newBuilder()
        .setContainerID(containerID)
        .setSource(source.getProtoBufMessage())
        .setTarget(target.getProtoBufMessage())
        .setAssignmentEpoch(epoch)
        .setDurableBlockCommitSequenceId(durableBCSID)
        .setSourceBlockCommitSequenceId(sourceBCSID)
        .setLatestSourcePutBlockTime(latestSourcePutBlockTime)
        .setOldestUnrecoveredPutBlockTime(oldestUnrecoveredPutBlockTime)
        .setReportTime(latestSourcePutBlockTime + 1)
        .setStatus(status);
    if (!failureCode.isEmpty()) {
      builder.setFailureCode(failureCode);
      builder.setMessage(failureCode);
    }
    return builder.build();
  }

  private static ContainerReplicaProto drReplica(long containerID,
      long durableBCSID) {
    return ContainerReplicaProto.newBuilder()
        .setContainerID(containerID)
        .setState(ContainerReplicaProto.State.OPEN)
        .setBlockCommitSequenceId(durableBCSID)
        .setIsDRReplica(true)
        .build();
  }

  private static ContainerProtos.DRContainerDeltaResponseProto response(
      long containerID, ContainerProtos.DRBlockDeltaRecord... deltas) {
    ContainerProtos.DRContainerDeltaResponseProto.Builder builder =
        ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
            .setContainerID(containerID);
    long maxBCSID = 0;
    for (ContainerProtos.DRBlockDeltaRecord delta : deltas) {
      builder.addDelta(delta);
      maxBCSID = Math.max(maxBCSID, delta.getBlockCommitSequenceId());
    }
    builder.setSourceBlockCommitSequenceId(maxBCSID);
    return builder.build();
  }

  private static ContainerProtos.DRContainerDeltaResponseProto noNewDeltas(
      long containerID, long sourceBcsId) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
            .DR_DELTA_NO_NEW_DELTAS)
        .setSourceContainerState(ContainerProtos.ContainerDataProto.State.OPEN)
        .setSourceBlockCommitSequenceId(sourceBcsId)
        .build();
  }

  private static ContainerProtos.DRContainerDeltaResponseProto
      closedSourceDeltaGap(long containerID, long sourceBcsId) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
            .DR_DELTA_GAP)
        .setSourceContainerState(
            ContainerProtos.ContainerDataProto.State.CLOSED)
        .setSourceBlockCommitSequenceId(sourceBcsId)
        .setSourceFinalBlockCommitSequenceId(sourceBcsId)
        .build();
  }

  private static ContainerProtos.DRBlockDeltaRecord delta(long containerID,
      long bcsId, long putBlockTime) {
    return ContainerProtos.DRBlockDeltaRecord.newBuilder()
        .setContainerID(containerID)
        .setBlockCommitSequenceId(bcsId)
        .setLocalID(bcsId)
        .setCommittedLength(1024L)
        .setPutBlockTime(putBlockTime)
        .setBlockData(BlockData.newBuilder()
            .setBlockID(DatanodeBlockID.newBuilder().setContainerID(containerID).setLocalID(bcsId))
            .build())
        .build();
  }

  private static final class QueueingPuller implements ContainerDRDeltaPuller {
    private final Queue<ContainerProtos.DRContainerDeltaResponseProto>
        responses;
    private ContainerDRTargetTask task;

    private QueueingPuller(
        ContainerProtos.DRContainerDeltaResponseProto... responses) {
      this.responses = new ArrayDeque<>(Arrays.asList(responses));
    }

    void setTask(ContainerDRTargetTask task) {
      this.task = task;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) {
      ContainerProtos.DRContainerDeltaResponseProto response =
          responses.poll();
      if (task != null && response == null) {
        task.cancel();
      }
      return response == null ?
          noNewDeltas(command.getContainerID(), fromBlockCommitSequenceId) :
          response;
    }
  }

  private static final class EmptyHeartbeatThenCancelPuller
      implements ContainerDRDeltaPuller {
    private final int cancelAfter;
    private ContainerDRTargetTask task;
    private int invocationCount;

    private EmptyHeartbeatThenCancelPuller(int cancelAfter) {
      this.cancelAfter = cancelAfter;
    }

    void setTask(ContainerDRTargetTask task) {
      this.task = task;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) {
      invocationCount++;
      if (invocationCount >= cancelAfter) {
        task.cancel();
      }
      return noNewDeltas(command.getContainerID(),
          fromBlockCommitSequenceId);
    }
  }

  private static final class FailoverSourcePuller
      implements ContainerDRDeltaPuller {
    private final DatanodeDetails successfulSource;
    private final ContainerProtos.DRContainerDeltaResponseProto response;
    private ContainerDRTargetTask task;
    private boolean delivered;

    private FailoverSourcePuller(DatanodeDetails successfulSource,
        ContainerProtos.DRContainerDeltaResponseProto response) {
      this.successfulSource = successfulSource;
      this.response = response;
    }

    void setTask(ContainerDRTargetTask task) {
      this.task = task;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) {
      if (delivered) {
        task.cancel();
        return noNewDeltas(command.getContainerID(),
            fromBlockCommitSequenceId);
      }
      delivered = true;
      return response;
    }

    @Override
    public DatanodeDetails getLastSuccessfulSource(
        DRStartTargetContainerReplicationCommand command) {
      return successfulSource;
    }
  }

  private static class TestApplyManager extends ContainerDRApplyManager {
    private long blockCommitSequenceId;

    TestApplyManager() {
      super(mock(KeyValueContainer.class), 0L, null, null,
          new ApplyOptions(Runnable::run, 1));
    }

    @Override
    public synchronized long getDurableBlockCommitSequenceId() {
      return blockCommitSequenceId;
    }

    @Override
    public synchronized ContainerDRApplyResult apply(
        ContainerProtos.DRContainerDeltaResponseProto response,
        DatanodeDetails source, List<DatanodeDetails> sources,
        long assignmentEpoch) throws IOException {
      long sourceBlockCommitSequenceId = response.hasSourceBlockCommitSequenceId() ?
          response.getSourceBlockCommitSequenceId() : blockCommitSequenceId;
      long latestPutBlockTime = 0L;
      long bytesApplied = 0L;
      long blocksApplied = 0L;
      for (ContainerProtos.DRBlockDeltaRecord delta : response.getDeltaList()) {
        sourceBlockCommitSequenceId = Math.max(sourceBlockCommitSequenceId,
            delta.getBlockCommitSequenceId());
        latestPutBlockTime = Math.max(latestPutBlockTime,
            delta.getPutBlockTime());
        if (delta.getBlockCommitSequenceId() > blockCommitSequenceId) {
          blockCommitSequenceId = delta.getBlockCommitSequenceId();
          bytesApplied += delta.getCommittedLength();
          blocksApplied++;
        }
      }
      return new ContainerDRApplyResult(blockCommitSequenceId,
          sourceBlockCommitSequenceId, latestPutBlockTime, 0L, bytesApplied,
          blocksApplied, "");
    }

    @Override
    synchronized void advanceFinalBlockCommitSequenceId(long containerID,
        long finalBlockCommitSequenceId, long assignmentEpoch) {
      blockCommitSequenceId = Math.max(blockCommitSequenceId,
          finalBlockCommitSequenceId);
    }
  }

  private static final class RecordingApplyManager
      extends TestApplyManager {
    private DatanodeDetails lastSource;

    @Override
    public ContainerDRApplyResult apply(
        ContainerProtos.DRContainerDeltaResponseProto response,
        DatanodeDetails source, List<DatanodeDetails> sources,
        long assignmentEpoch) {
      lastSource = source;
      try {
        return super.apply(response, source, sources, assignmentEpoch);
      } catch (IOException ex) {
        throw new IllegalStateException(ex);
      }
    }
  }

  private static final class RecordingCommandSink
      implements SCMDRReplicationManager.CommandSink {
    private final List<SCMCommand<?>> commands =
        new java.util.ArrayList<>();
    private final List<DatanodeDetails> targets =
        new java.util.ArrayList<>();

    @Override
    public void send(DatanodeDetails target, SCMCommand<?> command) {
      targets.add(target);
      commands.add(command);
    }

    /** Fallback drops a partial DR replica with a stale target cleanup command. */
    private List<DRCleanupStaleTargetContainerCommand> partialReplicaDropCommands() {
      List<DRCleanupStaleTargetContainerCommand> dropCommands =
          new java.util.ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof DRCleanupStaleTargetContainerCommand) {
          dropCommands.add((DRCleanupStaleTargetContainerCommand)command);
        }
      }
      return dropCommands;
    }

    private List<ReplicateContainerCommand> replicateCommands() {
      List<ReplicateContainerCommand> replicateCommands = new java.util.ArrayList<>();
      for (SCMCommand<?> command : commands) {
        if (command instanceof ReplicateContainerCommand) {
          replicateCommands.add((ReplicateContainerCommand) command);
        }
      }
      return replicateCommands;
    }

    private List<DatanodeDetails> replicateCommandDatanodes() {
      List<DatanodeDetails> datanodes = new java.util.ArrayList<>();
      for (int i = 0; i < commands.size(); i++) {
        if (commands.get(i) instanceof ReplicateContainerCommand) {
          datanodes.add(targets.get(i));
        }
      }
      return datanodes;
    }

    private int commandCount() {
      return commands.size();
    }
  }
}
