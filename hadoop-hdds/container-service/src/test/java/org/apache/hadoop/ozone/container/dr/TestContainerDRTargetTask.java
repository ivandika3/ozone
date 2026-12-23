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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DatanodeBlockID;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests target-side DR pull task behavior.
 */
class TestContainerDRTargetTask {

  @Test
  void resumesFromTargetDurableWatermarkAndAppliesPulledBatch() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    BatchThenCancelPuller puller = new BatchThenCancelPuller(
        response(1L, delta(1L, 8L)), heartbeat(1L, 8L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.firstFromBCSID).isEqualTo(7L);
    assertThat(applyManager.getDurableBlockCommitSequenceId())
        .isEqualTo(8L);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastDurableBCSID).isEqualTo(8L);
    assertThat(reporter.lastSourceBCSID).isEqualTo(8L);
    assertThat(reporter.sawStreaming).isTrue();
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.STREAMING);
  }

  @Test
  void ignoresCommandFromBcsidAheadOfLocalDurableWatermark() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    BatchThenCancelPuller puller = new BatchThenCancelPuller(
        response(1L, delta(1L, 8L)), heartbeat(1L, 8L));
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            ContainerDRProgressReporter.noop());
    puller.setTask(subject);

    subject.run();

    assertThat(puller.firstFromBCSID).isEqualTo(7L);
    assertThat(applyManager.getDurableBlockCommitSequenceId())
        .isEqualTo(8L);
  }

  @Test
  void recordsMetricsForAppliedBatchAndFailure() {
    ContainerDRMetrics metrics = ContainerDRMetrics.create();
    try {
      ContainerDRApplyManager applyManager = new TestApplyManager();
      BatchThenCancelPuller puller = new BatchThenCancelPuller(
          response(1L, delta(1L, 8L)), heartbeat(1L, 8L));
      ContainerDRTargetTask subject =
          new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
              ContainerDRProgressReporter.noop(), metrics);
      puller.setTask(subject);

      subject.run();

      assertThat(metrics.getBatches()).isEqualTo(1L);
      assertThat(metrics.getBytes()).isEqualTo(1024L);

      AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
      AtomicInteger retryCount = new AtomicInteger();
      RetryPolicy retryPolicy = cancellingRetryPolicy(taskRef, retryCount);
      ContainerDRTargetTask failingTask =
          new ContainerDRTargetTask(command(1L, 4L), applyManager,
              new RecordingPuller(new IOException("offline")),
              ContainerDRProgressReporter.noop(), metrics, retryPolicy);
      taskRef.set(failingTask);
      failingTask.run();

      assertThat(metrics.getFailures()).isEqualTo(1L);
    } finally {
      ContainerDRMetrics.unRegister();
    }
  }

  @Test
  void keepsTailingWhenHeartbeatHasNoNewDeltas() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 5L)));
    RecordingReporter reporter = new RecordingReporter();
    HeartbeatThenCancelPuller puller = new HeartbeatThenCancelPuller(2);
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastSourceBCSID).isEqualTo(5L);
  }

  @Test
  void backsOffWhenPullReturnsNoNewDeltas() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 5L)));
    NoNewDeltasPuller puller = new NoNewDeltasPuller();
    RecordingReporter reporter = new RecordingReporter();
    AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
    AtomicInteger retryCount = new AtomicInteger();
    RetryPolicy retryPolicy = cancellingRetryPolicy(taskRef, retryCount);
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter, null, retryPolicy);
    taskRef.set(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(1);
    assertThat(retryCount).hasValue(1);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastDurableBCSID).isEqualTo(5L);
  }

  @Test
  void reportsPullFailuresAndRetriesWithoutFailingTask() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    RecordingPuller puller = new RecordingPuller(new IOException("offline"));
    RecordingReporter reporter = new RecordingReporter();
    AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
    RetryPolicy retryPolicy = cancellingRetryPolicy(taskRef,
        new AtomicInteger());
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter, null, retryPolicy);
    taskRef.set(subject);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(subject.getLastError()).contains("offline");
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.STREAMING);
    assertThat(reporter.lastMessage).contains("offline");
  }

  @Test
  void cancelledInterruptDuringBackoffDoesNotReportFailure() {
    ContainerDRMetrics metrics = ContainerDRMetrics.create();
    try {
      ContainerDRApplyManager applyManager = new TestApplyManager();
      NoNewDeltasPuller puller = new NoNewDeltasPuller();
      RecordingReporter reporter = new RecordingReporter();
      AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
      RetryPolicy retryPolicy = interruptingCancellationRetryPolicy(taskRef);
      ContainerDRTargetTask subject =
          new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
              reporter, metrics, retryPolicy);
      taskRef.set(subject);

      subject.run();

      assertThat(subject.getState())
          .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
      assertThat(metrics.getFailures()).isZero();
      assertThat(reporter.lastState)
          .isNotEqualTo(ContainerDRTargetTask.State.FAILED);
    } finally {
      Thread.interrupted();
      ContainerDRMetrics.unRegister();
    }
  }

  @Test
  void cancelledInterruptDuringPullDoesNotReportFailure() {
    ContainerDRMetrics metrics = ContainerDRMetrics.create();
    try {
      ContainerDRApplyManager applyManager = new TestApplyManager();
      AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
      RecordingReporter reporter = new RecordingReporter();
      ContainerDRTargetTask subject =
          new ContainerDRTargetTask(command(1L, 3L), applyManager,
              new InterruptingCancellationPuller(taskRef), reporter, metrics);
      taskRef.set(subject);

      subject.run();

      assertThat(subject.getState())
          .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
      assertThat(metrics.getFailures()).isZero();
      assertThat(reporter.lastState)
          .isNotEqualTo(ContainerDRTargetTask.State.FAILED);
    } finally {
      Thread.interrupted();
      ContainerDRMetrics.unRegister();
    }
  }

  @Test
  void cancelledPullFailureWithoutInterruptDoesNotReportFailure() {
    ContainerDRMetrics metrics = ContainerDRMetrics.create();
    try {
      ContainerDRApplyManager applyManager = new TestApplyManager();
      AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
      RecordingReporter reporter = new RecordingReporter();
      ContainerDRTargetTask subject =
          new ContainerDRTargetTask(command(1L, 3L), applyManager,
              new NonInterruptingCancellationPuller(taskRef), reporter, metrics);
      taskRef.set(subject);

      subject.run();

      assertThat(subject.getState())
          .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
      assertThat(metrics.getFailures()).isZero();
      assertThat(reporter.lastState).isNull();
    } finally {
      ContainerDRMetrics.unRegister();
    }
  }

  @Test
  void cancellationAfterPullDoesNotProcessReturnedResponse() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        closedHeartbeat(1L, 7L, 10L), 1);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(applyManager.getDurableBlockCommitSequenceId()).isEqualTo(7L);
    assertThat(reporter.lastState).isNull();
  }

  @Test
  void cancellationAfterApplyDoesNotReportReturnedResult() {
    AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
    ContainerDRApplyManager applyManager =
        new CancellationAfterApplyManager(taskRef);
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        response(1L, delta(1L, 5L)), 100);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    taskRef.set(subject);
    puller.setTask(subject);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastState).isNull();
  }

  @Test
  void cancelledInterruptDuringApplyDoesNotReportFailure() {
    ContainerDRMetrics metrics = ContainerDRMetrics.create();
    try {
      AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
      ContainerDRApplyManager applyManager =
          new InterruptingCancellationApplyManager(taskRef);
      FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
          response(1L, delta(1L, 5L)), 100);
      RecordingReporter reporter = new RecordingReporter();
      ContainerDRTargetTask subject =
          new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
              reporter, metrics);
      taskRef.set(subject);
      puller.setTask(subject);

      subject.run();

      assertThat(subject.getState())
          .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
      assertThat(metrics.getFailures()).isZero();
      assertThat(reporter.lastState)
          .isNotEqualTo(ContainerDRTargetTask.State.FAILED);
    } finally {
      Thread.interrupted();
      ContainerDRMetrics.unRegister();
    }
  }

  @Test
  void closedSourceWithMissingEofDeltasRequiresExplicitGap() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        closedHeartbeat(1L, 5L), 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastState)
        .isNotEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
  }

  @ParameterizedTest
  @ValueSource(longs = {5L, 12L})
  void closedSourceGapWithEmptyTargetReportsDeltaGap(long finalBCSID) {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    ContainerProtos.DRContainerDeltaResponseProto response =
        closedHeartbeat(1L, 5L, finalBCSID).toBuilder()
            .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
                .DR_DELTA_GAP)
            .setStatusReason("DELTA_GAP")
            .build();
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        response, 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
    assertThat(reporter.lastMessage).isEqualTo("DELTA_GAP");
    assertThat(reporter.lastDurableBCSID).isZero();
    assertThat(reporter.lastSourceBCSID).isEqualTo(finalBCSID);
  }

  @Test
  void closedSourceWithOnlyNonEofBlocksCanCatchUpFromEmptyTarget() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    RecordingPuller puller = new RecordingPuller(
        closedHeartbeat(1L, 0L, 12L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CAUGHT_UP_CLOSED);
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.CAUGHT_UP_CLOSED);
    assertThat(reporter.lastDurableBCSID).isEqualTo(12L);
    assertThat(reporter.lastSourceBCSID).isEqualTo(12L);
  }

  @Test
  void closedSourceAndPartialTargetStopsWhenCaughtUp() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    RecordingPuller puller = new RecordingPuller(
        closedHeartbeat(1L, 7L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CAUGHT_UP_CLOSED);
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.CAUGHT_UP_CLOSED);
    assertThat(reporter.lastDurableBCSID).isEqualTo(7L);
  }

  @Test
  void staleClosedSourceWithLowerFinalBcsidDoesNotStopTask() throws IOException {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 100L)));
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        closedHeartbeat(1L, 80L), 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.NO_NEW_DELTAS);
    assertThat(reporter.lastDurableBCSID).isEqualTo(100L);
    assertThat(reporter.lastSourceBCSID).isEqualTo(100L);
  }

  @Test
  void closedSourceAdvancesReplicationWatermarkToFinalBcsid() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    RecordingPuller puller = new RecordingPuller(
        closedHeartbeat(1L, 7L, 10L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);

    subject.run();

    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CAUGHT_UP_CLOSED);
    assertThat(applyManager.getDurableBlockCommitSequenceId())
        .isEqualTo(10L);
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.CAUGHT_UP_CLOSED);
    assertThat(reporter.lastDurableBCSID).isEqualTo(10L);
    assertThat(reporter.lastSourceBCSID).isEqualTo(10L);
  }

  @Test
  void closedSourceDoesNotAdvanceFinalBcsidFromPartialDeltaBatch() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    ContainerProtos.DRContainerDeltaResponseProto first =
        response(1L, delta(1L, 7L)).toBuilder()
            .setSourceContainerState(
                ContainerProtos.ContainerDataProto.State.CLOSED)
            .setSourceFinalBlockCommitSequenceId(10L)
            .build();
    BatchThenCancelPuller puller = new BatchThenCancelPuller(first,
        closedHeartbeat(1L, 10L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(applyManager.getDurableBlockCommitSequenceId()).isEqualTo(7L);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
  }

  @Test
  void closedSourceDoesNotAdvanceFinalBcsidFromDeltaBearingHeartbeat() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    ContainerProtos.DRContainerDeltaResponseProto first =
        response(1L, delta(1L, 7L)).toBuilder()
            .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
                .DR_DELTA_NO_NEW_DELTAS)
            .setSourceContainerState(
                ContainerProtos.ContainerDataProto.State.CLOSED)
            .setSourceFinalBlockCommitSequenceId(10L)
            .build();
    BatchThenCancelPuller puller = new BatchThenCancelPuller(first,
        closedHeartbeat(1L, 10L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(applyManager.getDurableBlockCommitSequenceId()).isEqualTo(7L);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
  }

  @Test
  void closedSourceDoesNotAdvanceFinalBcsidWithoutExplicitStatus() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    ContainerProtos.DRContainerDeltaResponseProto response =
        ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
            .setContainerID(1L)
            .setSourceContainerState(
                ContainerProtos.ContainerDataProto.State.CLOSED)
            .setSourceBlockCommitSequenceId(7L)
            .setSourceFinalBlockCommitSequenceId(10L)
            .build();
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        response, 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(applyManager.getDurableBlockCommitSequenceId()).isEqualTo(7L);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
  }

  @Test
  void quasiClosedSourceAndPartialTargetKeepsTailing() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        quasiClosedHeartbeat(1L, 7L), 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(subject.getState())
        .isEqualTo(ContainerDRTargetTask.State.CANCELLED);
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.NO_NEW_DELTAS);
    assertThat(reporter.lastDurableBCSID).isEqualTo(7L);
  }

  @Test
  void reportsSourceProgressMonotonicallyAcrossSourceFailover() {
    ContainerDRApplyManager applyManager = new TestApplyManager();
    SequenceThenCancelPuller puller = new SequenceThenCancelPuller(
        heartbeat(1L, 100L), quasiClosedHeartbeat(1L, 80L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(2);
    assertThat(reporter.lastState)
        .isEqualTo(ContainerDRTargetTask.State.NO_NEW_DELTAS);
    assertThat(reporter.lastSourceBCSID).isEqualTo(100L);
  }

  @Test
  void releasesPullerAssignmentStateWhenTaskStops() {
    RecordingApplyManager applyManager = new RecordingApplyManager();
    apply(applyManager, response(1L, delta(1L, 7L)));
    RecordingPuller puller = new RecordingPuller(
        closedHeartbeat(1L, 7L));
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            ContainerDRProgressReporter.noop());

    subject.run();

    assertThat(puller.releasedContainerID).isEqualTo(1L);
    assertThat(puller.releasedAssignmentEpoch).isEqualTo(3L);
    assertThat(applyManager.releasedContainerID).isEqualTo(1L);
    assertThat(applyManager.releasedAssignmentEpoch).isEqualTo(3L);
  }

  @Test
  void appliesPulledBatchFromLastSuccessfulSource() {
    DatanodeDetails firstSource =
        MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails failoverSource =
        MockDatanodeDetails.randomDatanodeDetails();
    RecordingApplyManager applyManager = new RecordingApplyManager();
    BatchThenCancelPuller puller = new BatchThenCancelPuller(
        response(1L, delta(1L, 8L)), heartbeat(1L, 8L));
    puller.successfulSource = failoverSource;
    ContainerDRTargetTask subject = new ContainerDRTargetTask(
        command(1L, 3L, firstSource, failoverSource), applyManager,
        puller, ContainerDRProgressReporter.noop());
    puller.setTask(subject);

    subject.run();

    assertThat(applyManager.lastSource).isEqualTo(failoverSource);
    assertThat(applyManager.lastSources)
        .containsExactly(firstSource, failoverSource);
  }

  @ParameterizedTest
  @CsvSource({"BLOCK_UNAVAILABLE,12,12", "DELTA_GAP,12,12", "BLOCK_UNAVAILABLE,-1,5", "BLOCK_UNAVAILABLE,4,5"})
  void reportsFallbackAndProgressFromApplyResult(String fallbackReason, long finalBCSID, long expectedSourceBCSID) {
    RecordingApplyManager applyManager = new RecordingApplyManager();
    applyManager.nextResult = new ContainerDRApplyResult(3L, 5L, 500L,
        400L, 1024L, 1L, "Full-copy fallback required").withFallbackRequired(fallbackReason);
    ContainerProtos.DRContainerDeltaResponseProto.Builder response = response(1L, delta(1L, 5L)).toBuilder()
        .setSourceContainerState(ContainerProtos.ContainerDataProto.State.CLOSED);
    if (finalBCSID >= 0) {
      response.setSourceFinalBlockCommitSequenceId(finalBCSID);
    }
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(response.build(), 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRMetrics metrics = ContainerDRMetrics.create();
    try {
      ContainerDRTargetTask subject = new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
          reporter, metrics);
      puller.setTask(subject);

      subject.run();

      assertThat(subject.getState()).isEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
      assertThat(reporter.lastState).isEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
      assertThat(reporter.lastMessage).isEqualTo(fallbackReason);
      assertThat(reporter.lastDurableBCSID).isEqualTo(3L);
      assertThat(reporter.lastSourceBCSID).isEqualTo(expectedSourceBCSID);
      assertThat(reporter.lastLatestSourcePutBlockTime).isEqualTo(500L);
      assertThat(reporter.lastOldestUnrecoveredPutBlockTime).isEqualTo(400L);
      assertThat(reporter.sawStreaming).isFalse();
      assertThat(puller.invocationCount).isEqualTo(1);
      assertThat(metrics.getBatches()).isEqualTo(1L);
      assertThat(metrics.getBytes()).isEqualTo(1024L);
    } finally {
      ContainerDRMetrics.unRegister();
    }
  }

  @Test
  void reportsOldestUnrecoveredPutBlockTimeFromApplyResult() {
    RecordingApplyManager applyManager = new RecordingApplyManager();
    applyManager.nextResult = new ContainerDRApplyResult(3L, 5L, 500L,
        400L, 1024L, 1L, "");
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        response(1L, delta(1L, 5L)), 2);
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(reporter.lastDurableBCSID).isEqualTo(3L);
    assertThat(reporter.lastSourceBCSID).isEqualTo(5L);
    assertThat(reporter.lastOldestUnrecoveredPutBlockTime).isEqualTo(400L);
  }

  @Test
  void keepsOldestUnrecoveredPutBlockTimeUntilDurableCatchesUp() {
    RecordingApplyManager applyManager = new RecordingApplyManager();
    applyManager.nextResult = new ContainerDRApplyResult(3L, 5L, 500L,
        400L, 1024L, 1L, "");
    SequenceThenCancelPuller puller = new SequenceThenCancelPuller(
        response(1L, delta(1L, 5L)), heartbeat(1L, 5L));
    RecordingReporter reporter = new RecordingReporter();
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter);
    puller.setTask(subject);

    subject.run();

    assertThat(reporter.lastDurableBCSID).isEqualTo(3L);
    assertThat(reporter.lastSourceBCSID).isEqualTo(5L);
    assertThat(reporter.lastOldestUnrecoveredPutBlockTime).isEqualTo(400L);
  }

  @Test
  void backsOffWithoutClearingOldestUnrecoveredPutBlockTimeWhenApplyDoesNotAdvance() {
    RecordingApplyManager applyManager = new RecordingApplyManager();
    applyManager.nextResult = new ContainerDRApplyResult(0L, 5L, 500L,
        400L, 0L, 0L, "missing chunk");
    FixedResponseThenCancelPuller puller = new FixedResponseThenCancelPuller(
        response(1L, delta(1L, 5L)), 2);
    RecordingReporter reporter = new RecordingReporter();
    AtomicReference<ContainerDRTargetTask> taskRef = new AtomicReference<>();
    AtomicInteger retryCount = new AtomicInteger();
    RetryPolicy retryPolicy = cancellingRetryPolicy(taskRef, retryCount);
    ContainerDRTargetTask subject =
        new ContainerDRTargetTask(command(1L, 3L), applyManager, puller,
            reporter, null, retryPolicy);
    puller.setTask(subject);
    taskRef.set(subject);

    subject.run();

    assertThat(puller.invocationCount).isEqualTo(1);
    assertThat(retryCount).hasValue(1);
    assertThat(reporter.lastOldestUnrecoveredPutBlockTime).isEqualTo(400L);
    assertThat(reporter.lastMessage).isEqualTo("missing chunk");
  }

  private static ContainerDRApplyResult apply(ContainerDRApplyManager subject,
      ContainerProtos.DRContainerDeltaResponseProto response) {
    try {
      return subject.apply(response, null, Collections.emptyList(), 0L);
    } catch (IOException ex) {
      throw new IllegalStateException(ex);
    }
  }

  private static DRStartTargetContainerReplicationCommand command(long containerID,
      long epoch) {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID, source, target, epoch);
  }

  private static DRStartTargetContainerReplicationCommand command(long containerID,
      long epoch, DatanodeDetails... sources) {
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID, Arrays.asList(sources),
        target, epoch);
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

  private static ContainerProtos.DRContainerDeltaResponseProto heartbeat(
      long containerID, long sourceBCSID) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
            .DR_DELTA_NO_NEW_DELTAS)
        .setSourceBlockCommitSequenceId(sourceBCSID)
        .build();
  }

  private static ContainerProtos.DRContainerDeltaResponseProto closedHeartbeat(
      long containerID, long sourceBCSID) {
    return closedHeartbeat(containerID, sourceBCSID, sourceBCSID);
  }

  private static ContainerProtos.DRContainerDeltaResponseProto closedHeartbeat(
      long containerID, long sourceBCSID, long finalBCSID) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
            .DR_DELTA_NO_NEW_DELTAS)
        .setSourceContainerState(ContainerProtos.ContainerDataProto.State.CLOSED)
        .setSourceBlockCommitSequenceId(sourceBCSID)
        .setSourceFinalBlockCommitSequenceId(finalBCSID)
        .build();
  }

  private static ContainerProtos.DRContainerDeltaResponseProto quasiClosedHeartbeat(
      long containerID, long sourceBCSID) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
            .DR_DELTA_NO_NEW_DELTAS)
        .setSourceContainerState(
            ContainerProtos.ContainerDataProto.State.QUASI_CLOSED)
        .setSourceBlockCommitSequenceId(sourceBCSID)
        .build();
  }

  private static ContainerProtos.DRBlockDeltaRecord delta(long containerID,
      long bcsId) {
    return ContainerProtos.DRBlockDeltaRecord.newBuilder()
        .setContainerID(containerID)
        .setBlockCommitSequenceId(bcsId)
        .setLocalID(bcsId)
        .setCommittedLength(1024L)
        .setPutBlockTime(123L)
        .setBlockData(BlockData.newBuilder()
          .setBlockID(DatanodeBlockID.newBuilder().setContainerID(containerID).setLocalID(bcsId))
          .build())
        .build();
  }

  private static final class RecordingPuller implements ContainerDRDeltaPuller {
    private final ContainerProtos.DRContainerDeltaResponseProto response;
    private final IOException failure;
    private long firstFromBCSID = -1;
    private long lastFromBCSID;
    private int invocationCount;
    private long releasedContainerID = -1;
    private long releasedAssignmentEpoch = -1;

    private RecordingPuller(
        ContainerProtos.DRContainerDeltaResponseProto response) {
      this.response = response;
      this.failure = null;
    }

    private RecordingPuller(IOException failure) {
      this.response = null;
      this.failure = failure;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command, long fromBlockCommitSequenceId)
        throws IOException {
      invocationCount++;
      if (firstFromBCSID == -1) {
        firstFromBCSID = fromBlockCommitSequenceId;
      }
      lastFromBCSID = fromBlockCommitSequenceId;
      if (failure != null) {
        throw failure;
      }
      return response;
    }

    @Override
    public void release(DRStartTargetContainerReplicationCommand command) {
      releasedContainerID = command.getContainerID();
      releasedAssignmentEpoch = command.getAssignmentEpoch();
    }
  }

  private static final class BatchThenCancelPuller
      implements ContainerDRDeltaPuller {
    private final java.util.List<ContainerProtos.DRContainerDeltaResponseProto>
        responses;
    private ContainerDRTargetTask task;
    private long firstFromBCSID = -1;
    private int invocationCount;
    private DatanodeDetails successfulSource;

    private BatchThenCancelPuller(
        ContainerProtos.DRContainerDeltaResponseProto first,
        ContainerProtos.DRContainerDeltaResponseProto second) {
      this.responses = Arrays.asList(first, second);
    }

    void setTask(ContainerDRTargetTask task) {
      this.task = task;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command, long fromBlockCommitSequenceId) {
      invocationCount++;
      if (firstFromBCSID == -1) {
        firstFromBCSID = fromBlockCommitSequenceId;
      }
      if (invocationCount >= responses.size()) {
        task.cancel();
      }
      return responses.get(invocationCount - 1);
    }

    @Override
    public DatanodeDetails getLastSuccessfulSource(
        DRStartTargetContainerReplicationCommand command) {
      return successfulSource == null ? command.getSource() : successfulSource;
    }
  }

  private static final class HeartbeatThenCancelPuller
      implements ContainerDRDeltaPuller {
    private final int cancelAfter;
    private ContainerDRTargetTask task;
    private int invocationCount;

    private HeartbeatThenCancelPuller(int cancelAfter) {
      this.cancelAfter = cancelAfter;
    }

    void setTask(ContainerDRTargetTask task) {
      this.task = task;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command, long fromBlockCommitSequenceId) {
      invocationCount++;
      if (invocationCount >= cancelAfter) {
        task.cancel();
      }
      return heartbeat(command.getContainerID(), fromBlockCommitSequenceId);
    }
  }

  private static final class FixedResponseThenCancelPuller
      implements ContainerDRDeltaPuller {
    private final ContainerProtos.DRContainerDeltaResponseProto response;
    private final int cancelAfter;
    private ContainerDRTargetTask task;
    private int invocationCount;

    private FixedResponseThenCancelPuller(
        ContainerProtos.DRContainerDeltaResponseProto response,
        int cancelAfter) {
      this.response = response;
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
      return response;
    }
  }

  private static final class SequenceThenCancelPuller
      implements ContainerDRDeltaPuller {
    private final java.util.List<ContainerProtos.DRContainerDeltaResponseProto>
        responses;
    private ContainerDRTargetTask task;
    private int invocationCount;

    private SequenceThenCancelPuller(
        ContainerProtos.DRContainerDeltaResponseProto first,
        ContainerProtos.DRContainerDeltaResponseProto second) {
      this.responses = Arrays.asList(first, second);
    }

    void setTask(ContainerDRTargetTask task) {
      this.task = task;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) {
      invocationCount++;
      if (invocationCount >= responses.size()) {
        task.cancel();
      }
      return responses.get(invocationCount - 1);
    }
  }

  private static final class NoNewDeltasPuller
      implements ContainerDRDeltaPuller {
    private int invocationCount;

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) {
      invocationCount++;
      return heartbeat(command.getContainerID(), fromBlockCommitSequenceId);
    }
  }

  private static RetryPolicy cancellingRetryPolicy(
      AtomicReference<ContainerDRTargetTask> taskRef,
      AtomicInteger retryCount) {
    return (exception, retries, failovers, isIdempotentOrAtMostOnce) -> {
      retryCount.incrementAndGet();
      taskRef.get().cancel();
      return RetryPolicy.RetryAction.RETRY;
    };
  }

  private static RetryPolicy interruptingCancellationRetryPolicy(
      AtomicReference<ContainerDRTargetTask> taskRef) {
    return (exception, retries, failovers, isIdempotentOrAtMostOnce) -> {
      taskRef.get().cancel();
      Thread.currentThread().interrupt();
      return new RetryPolicy.RetryAction(
          RetryPolicy.RetryAction.RetryDecision.RETRY, 1);
    };
  }

  private static IOException interruptedIOException(String message) {
    return new IOException(message, new InterruptedException(message));
  }

  private static final class InterruptingCancellationPuller
      implements ContainerDRDeltaPuller {
    private final AtomicReference<ContainerDRTargetTask> taskRef;

    private InterruptingCancellationPuller(
        AtomicReference<ContainerDRTargetTask> taskRef) {
      this.taskRef = taskRef;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) throws IOException {
      taskRef.get().cancel();
      Thread.currentThread().interrupt();
      throw interruptedIOException("interrupted pull");
    }
  }

  private static final class NonInterruptingCancellationPuller
      implements ContainerDRDeltaPuller {
    private final AtomicReference<ContainerDRTargetTask> taskRef;

    private NonInterruptingCancellationPuller(
        AtomicReference<ContainerDRTargetTask> taskRef) {
      this.taskRef = taskRef;
    }

    @Override
    public ContainerProtos.DRContainerDeltaResponseProto pull(
        DRStartTargetContainerReplicationCommand command,
        long fromBlockCommitSequenceId) throws IOException {
      taskRef.get().cancel();
      throw new IOException("gRPC channel closed");
    }
  }

  private static final class RecordingReporter
      implements ContainerDRProgressReporter {
    private long lastDurableBCSID;
    private long lastSourceBCSID;
    private long lastLatestSourcePutBlockTime;
    private long lastOldestUnrecoveredPutBlockTime;
    private ContainerDRTargetTask.State lastState;
    private String lastMessage;
    private boolean sawStreaming;

    @Override
    public void report(DRStartTargetContainerReplicationCommand command,
        long durableBlockCommitSequenceId, long sourceBlockCommitSequenceId,
        long latestSourcePutBlockTime, long oldestUnrecoveredPutBlockTime,
        ContainerDRTargetTask.State state, String message) {
      lastDurableBCSID = durableBlockCommitSequenceId;
      lastSourceBCSID = sourceBlockCommitSequenceId;
      lastLatestSourcePutBlockTime = latestSourcePutBlockTime;
      lastOldestUnrecoveredPutBlockTime = oldestUnrecoveredPutBlockTime;
      lastState = state;
      lastMessage = message;
      if (state == ContainerDRTargetTask.State.STREAMING) {
        sawStreaming = true;
      }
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

  private static final class InterruptingCancellationApplyManager
      extends TestApplyManager {
    private final AtomicReference<ContainerDRTargetTask> taskRef;

    private InterruptingCancellationApplyManager(
        AtomicReference<ContainerDRTargetTask> taskRef) {
      this.taskRef = taskRef;
    }

    @Override
    public ContainerDRApplyResult apply(
        ContainerProtos.DRContainerDeltaResponseProto response,
        DatanodeDetails source, List<DatanodeDetails> sources,
        long assignmentEpoch) throws IOException {
      taskRef.get().cancel();
      Thread.currentThread().interrupt();
      throw interruptedIOException("interrupted apply");
    }
  }

  private static final class CancellationAfterApplyManager
      extends TestApplyManager {
    private final AtomicReference<ContainerDRTargetTask> taskRef;

    private CancellationAfterApplyManager(
        AtomicReference<ContainerDRTargetTask> taskRef) {
      this.taskRef = taskRef;
    }

    @Override
    public ContainerDRApplyResult apply(
        ContainerProtos.DRContainerDeltaResponseProto response,
        DatanodeDetails source, List<DatanodeDetails> sources,
        long assignmentEpoch) {
      taskRef.get().cancel();
      return new ContainerDRApplyResult(5L, 5L, 0L, 0L, 1024L, 1L, "");
    }
  }

  private static final class RecordingApplyManager
      extends TestApplyManager {
    private DatanodeDetails lastSource;
    private List<DatanodeDetails> lastSources;
    private long releasedContainerID = -1;
    private long releasedAssignmentEpoch = -1;
    private ContainerDRApplyResult nextResult;

    @Override
    public ContainerDRApplyResult apply(
        ContainerProtos.DRContainerDeltaResponseProto response,
        DatanodeDetails source, List<DatanodeDetails> sources,
        long assignmentEpoch) {
      lastSource = source;
      lastSources = sources;
      if (nextResult != null) {
        return nextResult;
      }
      try {
        return super.apply(response, source, sources, assignmentEpoch);
      } catch (IOException ex) {
        throw new IllegalStateException(ex);
      }
    }

    @Override
    public void release(DRStartTargetContainerReplicationCommand command) {
      releasedContainerID = command.getContainerID();
      releasedAssignmentEpoch = command.getAssignmentEpoch();
    }
  }
}
