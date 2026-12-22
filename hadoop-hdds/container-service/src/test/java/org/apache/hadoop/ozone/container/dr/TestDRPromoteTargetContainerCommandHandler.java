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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.MoreExecutors;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRPromoteTargetContainerCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests target-side DR promotion command handling.
 */
class TestDRPromoteTargetContainerCommandHandler {
  @Test
  void promotesTargetContainerWithEpochAndFinalBcsid() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ofSeconds(1), executor);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    StateContext context = mock(StateContext.class);
    ContainerReplicaProto report = ContainerReplicaProto.newBuilder()
        .setContainerID(1L)
        .setState(ContainerReplicaProto.State.CLOSED)
        .build();
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    when(container.getContainerData()).thenReturn(containerData);
    when(containerData.isDrReplica()).thenReturn(true);
    when(container.getContainerReport()).thenReturn(report);
    DRPromoteTargetContainerCommand command =
        command();

    subject.handle(command, ozoneContainer, context, null);

    assertThat(subject.getQueuedCount()).isOne();
    assertThat(subject.getInvocationCount()).isZero();
    assertThat(registry.isPromotionInProgress(1L)).isTrue();
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
    executor.runNext();

    verify(container).writeLockInterruptibly();
    verify(container).promoteDrReplica(7L, 12L);
    verify(container).writeUnlock();
    verify(context).sendIncrementalContainerReport(report);
    assertThat(subject.getQueuedCount()).isZero();
    assertThat(subject.getInvocationCount()).isOne();
    assertThat(registry.isPromotionInProgress(1L)).isFalse();
    assertThat(subject.getCommandType())
        .isEqualTo(SCMCommandProto.Type.drPromoteTargetContainerCommand);
  }

  @Test
  void doesNotCancelMatchingTaskBeforePromotion() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    RecordingTask task = new RecordingTask(1L, 7L);
    ContainerDRTargetTaskRegistry.ActiveTask activeTask =
        registry.register(task);
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ofSeconds(1), executor);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    when(container.getContainerData()).thenReturn(containerData);
    when(containerData.isDrReplica()).thenReturn(true);

    subject.handle(command(),
        ozoneContainer, null, null);
    activeTask.finished();
    executor.runNext();

    assertThat(task.cancelled).isFalse();
    verify(container).promoteDrReplica(7L, 12L);
  }

  @Test
  void timeoutLeavesContainerUnchanged() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    RecordingTask task = new RecordingTask(1L, 7L);
    registry.register(task);
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ZERO, executor);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);

    subject.handle(command(),
        ozoneContainer, null, null);
    executor.runNext();

    assertThat(task.cancelled).isFalse();
    verify(ozoneContainer, never()).getController();
    assertThat(registry.isPromotionInProgress(1L)).isFalse();
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
  }

  @Test
  void staleContainerReferenceIsNotPromoted() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ofSeconds(1), executor);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container).thenReturn(null);

    subject.handle(command(),
        ozoneContainer, null, null);
    executor.runNext();

    verify(container).writeLockInterruptibly();
    verify(container, never()).promoteDrReplica(7L, 12L);
    verify(container).writeUnlock();
  }

  @Test
  void alreadyPromotedMatchingClosedContainerIsReported() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ofSeconds(1), executor);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    StateContext context = mock(StateContext.class);
    ContainerReplicaProto report = ContainerReplicaProto.newBuilder()
        .setContainerID(1L)
        .setState(ContainerReplicaProto.State.CLOSED)
        .build();
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    when(container.getContainerData()).thenReturn(containerData);
    when(containerData.isDrReplica()).thenReturn(false);
    when(containerData.getDrAssignmentEpoch()).thenReturn(7L);
    when(containerData.getBlockCommitSequenceId()).thenReturn(12L);
    when(containerData.getState())
        .thenReturn(ContainerProtos.ContainerDataProto.State.CLOSED);
    when(container.getContainerReport()).thenReturn(report);

    subject.handle(command(),
        ozoneContainer, context, null);
    executor.runNext();

    verify(container, never()).promoteDrReplica(7L, 12L);
    verify(context).sendIncrementalContainerReport(report);
  }

  @ParameterizedTest
  @CsvSource({
      "8, CLOSED, 12",
      "7, OPEN, 12",
      "7, CLOSED, 13"
  })
  void normalContainerMustMatchPromotionToBeReportedAsAlreadyPromoted(
      long localEpoch, ContainerProtos.ContainerDataProto.State state,
      long localBcsid) throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ofSeconds(1), executor);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    StateContext context = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    when(container.getContainerData()).thenReturn(containerData);
    when(containerData.isDrReplica()).thenReturn(false);
    when(containerData.getDrAssignmentEpoch()).thenReturn(localEpoch);
    when(containerData.getBlockCommitSequenceId()).thenReturn(localBcsid);
    when(containerData.getState()).thenReturn(state);

    subject.handle(command(),
        ozoneContainer, context, null);
    executor.runNext();

    verify(container, never()).promoteDrReplica(7L, 12L);
    verify(container, never()).getContainerReport();
    verify(context, never()).sendIncrementalContainerReport(
        org.mockito.ArgumentMatchers.any());
  }

  @Test
  void cleanupReceivedWhilePromotionIsQueuedInvalidatesPromotion() {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    QueuedExecutorService executor = new QueuedExecutorService();
    DRPromoteTargetContainerCommandHandler promotionHandler =
        new DRPromoteTargetContainerCommandHandler(registry,
            Duration.ofSeconds(1), executor, 1);
    DRCleanupStaleTargetContainerCommandHandler cleanupHandler =
        new DRCleanupStaleTargetContainerCommandHandler(
            registry, Duration.ofSeconds(1), null,
            MoreExecutors.newDirectExecutorService(), 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);

    promotionHandler.handle(
        new DRPromoteTargetContainerCommand(1L, 7L, 12L),
        ozoneContainer, null, null);
    cleanupHandler.handle(
        new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, null, null);
    executor.runNext();

    verify(ozoneContainer, never()).getController();
  }

  @Test
  void commandRoundTripsThroughProto() {
    DRPromoteTargetContainerCommand command =
        command();

    DRPromoteTargetContainerCommand roundTrip =
        DRPromoteTargetContainerCommand.getFromProtobuf(command.getProto());

    assertThat(roundTrip.getContainerID()).isEqualTo(1L);
    assertThat(roundTrip.getAssignmentEpoch()).isEqualTo(7L);
    assertThat(roundTrip.getFinalBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(roundTrip.getType())
        .isEqualTo(SCMCommandProto.Type.drPromoteTargetContainerCommand);
  }

  @Test
  void executorRejectionReleasesReservationButKeepsStartBoundary() {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    ExecutorService executor = mock(ExecutorService.class);
    doThrow(new RejectedExecutionException("test"))
        .when(executor).execute(any(Runnable.class));
    DRPromoteTargetContainerCommandHandler subject =
        newHandler(registry, Duration.ofSeconds(1), executor);

    subject.handle(command(),
        mock(OzoneContainer.class), null, null);

    assertThat(subject.getQueuedCount()).isZero();
    assertThat(registry.isPromotionInProgress(1L)).isFalse();
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
  }

  private static DRPromoteTargetContainerCommandHandler newHandler(
      ContainerDRTargetTaskRegistry registry, Duration taskStopTimeout,
      ExecutorService executor) {
    return new DRPromoteTargetContainerCommandHandler(registry,
        taskStopTimeout, executor, 1);
  }

  private static DRPromoteTargetContainerCommand command() {
    return new DRPromoteTargetContainerCommand(1L, 7L, 12L);
  }

  private static final class RecordingTask implements ContainerDRTask {
    private final long containerID;
    private final long assignmentEpoch;
    private boolean cancelled;

    private RecordingTask(long containerID, long assignmentEpoch) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
    }

    @Override
    public long getContainerID() {
      return containerID;
    }

    @Override
    public long getAssignmentEpoch() {
      return assignmentEpoch;
    }

    @Override
    public void cancel() {
      cancelled = true;
    }

    @Override
    public void run() {
    }
  }

  private static final class QueuedExecutorService
      extends AbstractExecutorService {
    private final List<Runnable> commands = new ArrayList<>();
    private boolean shutdown;

    void runNext() {
      commands.remove(0).run();
    }

    @Override
    public void shutdown() {
      shutdown = true;
    }

    @Override
    public List<Runnable> shutdownNow() {
      shutdown = true;
      return new ArrayList<>(commands);
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return shutdown;
    }

    @Override
    public void execute(Runnable command) {
      commands.add(command);
    }
  }
}
