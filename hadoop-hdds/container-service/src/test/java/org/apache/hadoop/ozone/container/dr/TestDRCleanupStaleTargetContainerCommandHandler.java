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
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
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
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests stale target-side DR cleanup command handling.
 */
class TestDRCleanupStaleTargetContainerCommandHandler {

  @Test
  void doesNotDeleteNormalReplica() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRCleanupStaleTargetContainerCommandHandler subject = subject(registry);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(false, 0L);
    StateContext context = mock(StateContext.class);
    when(container.getContainerReport()).thenReturn(containerReport(false, 0L));
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(container).writeLockInterruptibly();
    verify(container).writeUnlock();
    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
    assertDeletedReport(context, 7L);
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
  }

  @Test
  void doesNotDeleteDrReplicaWithDifferentEpoch() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRCleanupStaleTargetContainerCommandHandler subject = subject(registry);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(true, 8L);
    StateContext context = mock(StateContext.class);
    when(container.getContainerReport()).thenReturn(containerReport(true, 8L));
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(container).writeLockInterruptibly();
    verify(container).writeUnlock();
    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
    assertDeletedReport(context, 7L);
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
    assertThat(registry.isInvalidStartEpoch(1L, 8L)).isFalse();
  }

  @Test
  void deletesMatchingDrReplica() throws Exception {
    DRCleanupStaleTargetContainerCommandHandler subject = subject();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(true, 7L);
    StateContext context = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container, container, null);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller).deleteContainer(1L, true);
    verify(context).sendIncrementalContainerReport(
        any(ContainerReplicaProto.class));
  }

  @Test
  void holdsContainerWriteLockThroughDeletion() throws Exception {
    DRCleanupStaleTargetContainerCommandHandler subject = subject();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(true, 7L);
    StateContext context = mock(StateContext.class);
    AtomicBoolean writeLocked = new AtomicBoolean();
    AtomicBoolean deletedWithoutWriteLock = new AtomicBoolean();
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container, container, null);
    doAnswer(invocation -> {
      writeLocked.set(true);
      return null;
    }).when(container).writeLockInterruptibly();
    doAnswer(invocation -> {
      writeLocked.set(false);
      return null;
    }).when(container).writeUnlock();
    doAnswer(invocation -> {
      deletedWithoutWriteLock.set(!writeLocked.get());
      return null;
    }).when(controller).deleteContainer(1L, true);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    assertThat(deletedWithoutWriteLock).isFalse();
    verify(container).writeLockInterruptibly();
    verify(container).writeUnlock();
  }

  @Test
  void doesNotDeleteMatchingReplicaPromotedBeforeWriteLockIsAcquired()
      throws Exception {
    DRCleanupStaleTargetContainerCommandHandler subject = subject();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    StateContext context = mock(StateContext.class);
    AtomicBoolean drReplica = new AtomicBoolean(true);
    when(container.getContainerData()).thenReturn(containerData);
    when(containerData.isDrReplica()).thenAnswer(
        invocation -> drReplica.get());
    when(containerData.getDrAssignmentEpoch()).thenReturn(7L);
    when(container.getContainerReport()).thenReturn(
        ContainerReplicaProto.newBuilder()
            .setContainerID(1L)
            .setState(ContainerReplicaProto.State.CLOSED)
            .setDrAssignmentEpoch(7L)
            .build());
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container, container);
    doAnswer(invocation -> {
      drReplica.set(false);
      return null;
    }).when(container).writeLockInterruptibly();

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
    ArgumentCaptor<ContainerReplicaProto> captor =
        ArgumentCaptor.forClass(ContainerReplicaProto.class);
    verify(context, org.mockito.Mockito.times(2))
        .sendIncrementalContainerReport(captor.capture());
    assertThat(captor.getAllValues()).anySatisfy(report -> {
      assertThat(report.getState())
          .isEqualTo(ContainerReplicaProto.State.CLOSED);
      assertThat(report.getIsDRReplica()).isFalse();
      assertThat(report.getDrAssignmentEpoch()).isEqualTo(7L);
    });
    assertThat(captor.getAllValues()).anySatisfy(report -> {
      assertThat(report.getState())
          .isEqualTo(ContainerReplicaProto.State.DELETED);
      assertThat(report.getIsDRReplica()).isTrue();
      assertThat(report.getDrAssignmentEpoch()).isEqualTo(7L);
    });
  }

  @Test
  void defersCleanupWhenContainerIsReplacedByMatchingReplica()
      throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRCleanupStaleTargetContainerCommandHandler subject = subject(registry);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer original = mockContainer(true, 7L);
    KeyValueContainer replacement = mockContainer(true, 7L);
    StateContext context = mock(StateContext.class);
    when(replacement.getContainerReport()).thenReturn(containerReport(true, 7L));
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(original, replacement);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
    ArgumentCaptor<ContainerReplicaProto> captor =
        ArgumentCaptor.forClass(ContainerReplicaProto.class);
    verify(context).sendIncrementalContainerReport(captor.capture());
    assertThat(captor.getValue().getState())
        .isEqualTo(ContainerReplicaProto.State.CLOSED);
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isFalse();
  }

  @Test
  void interruptionWhileWaitingForWriteLockReleasesCleanupReservation()
      throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    java.util.concurrent.CountDownLatch lockAttempted =
        new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch interrupted =
        new java.util.concurrent.CountDownLatch(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(
            registry, Duration.ofSeconds(1), null, executor, 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(true, 7L);
    StateContext context = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    doAnswer(invocation -> {
      lockAttempted.countDown();
      try {
        new java.util.concurrent.CountDownLatch(1).await();
      } catch (InterruptedException e) {
        interrupted.countDown();
        throw e;
      }
      return null;
    }).when(container).writeLockInterruptibly();

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);
    assertThat(lockAttempted.await(5, TimeUnit.SECONDS)).isTrue();
    executor.shutdownNow();

    assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    assertThat(registry.isCleanupInProgress(1L)).isFalse();
    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
    verify(container, never()).writeUnlock();
    verify(context, never())
        .sendIncrementalContainerReport(any(ContainerReplicaProto.class));
  }

  @Test
  void doesNotAcknowledgeWhenDeleteLeavesContainerPresent() throws Exception {
    ContainerDRMetrics metrics = mock(ContainerDRMetrics.class);
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(
            new ContainerDRTargetTaskRegistry(), Duration.ofSeconds(1),
            metrics, MoreExecutors.newDirectExecutorService(), 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(true, 7L);
    StateContext context = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    when(container.getContainerReport()).thenReturn(
        ContainerReplicaProto.newBuilder()
            .setContainerID(1L)
            .setState(ContainerReplicaProto.State.OPEN)
            .setIsDRReplica(true)
            .setDrAssignmentEpoch(7L)
            .build());

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller).deleteContainer(1L, true);
    ArgumentCaptor<ContainerReplicaProto> captor =
        ArgumentCaptor.forClass(ContainerReplicaProto.class);
    verify(context).sendIncrementalContainerReport(captor.capture());
    assertThat(captor.getValue().getState())
        .isEqualTo(ContainerReplicaProto.State.OPEN);
    verify(metrics, never()).incrCompletedStaleTargetCleanups();
    assertThat(subject.getQueuedCount()).isZero();
  }

  @Test
  void acknowledgesAlreadyMissingContainer() throws Exception {
    DRCleanupStaleTargetContainerCommandHandler subject = subject();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    StateContext context = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(null);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
    ArgumentCaptor<ContainerReplicaProto> captor =
        ArgumentCaptor.forClass(ContainerReplicaProto.class);
    verify(context).sendIncrementalContainerReport(captor.capture());
    ContainerReplicaProto report = captor.getValue();
    assertThat(report.getContainerID()).isEqualTo(1L);
    assertThat(report.getState())
        .isEqualTo(ContainerReplicaProto.State.DELETED);
    assertThat(report.getIsDRReplica()).isTrue();
    assertThat(report.getDrAssignmentEpoch()).isEqualTo(7L);
    assertThat(report.getDrEnabled()).isTrue();
  }

  @Test
  void acknowledgesMissingCleanupWithDifferentEpochTask() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    registry.register(new RecordingTask(1L, 8L));
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(
            registry, Duration.ofSeconds(1), null,
            MoreExecutors.newDirectExecutorService(), 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    StateContext context = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(null);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller).getContainer(1L);
    assertDeletedReport(context, 7L);
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
    assertThat(registry.isInvalidStartEpoch(1L, 8L)).isFalse();
  }

  @Test
  void acknowledgesNormalReplacementInstalledAfterDelete() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRCleanupStaleTargetContainerCommandHandler subject = subject(registry);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer stale = mockContainer(true, 7L);
    KeyValueContainer replacement = mockContainer(false, 0L);
    StateContext context = mock(StateContext.class);
    when(replacement.getContainerReport()).thenReturn(containerReport(false, 0L));
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(stale, stale, replacement);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, context, null);

    verify(controller).deleteContainer(1L, true);
    assertDeletedReport(context, 7L);
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isTrue();
  }

  @Test
  void leavesContainerWhenMatchingTaskDoesNotStop() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    registry.register(new RecordingTask(1L, 7L));
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(
            registry, Duration.ZERO, null,
            MoreExecutors.newDirectExecutorService(), 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    when(ozoneContainer.getController()).thenReturn(controller);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, mock(StateContext.class), null);

    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
  }

  @Test
  void leavesContainerWhenDifferentEpochTaskIsActive() throws Exception {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    registry.register(new RecordingTask(1L, 8L));
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(
            registry, Duration.ofSeconds(1), null,
            MoreExecutors.newDirectExecutorService(), 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mockContainer(true, 7L);
    when(container.getContainerReport()).thenReturn(
        ContainerReplicaProto.newBuilder()
            .setContainerID(1L)
            .setState(ContainerReplicaProto.State.OPEN)
            .setIsDRReplica(true)
            .setDrAssignmentEpoch(7L)
            .build());
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        ozoneContainer, mock(StateContext.class), null);

    verify(controller, never()).deleteContainer(anyLong(), anyBoolean());
  }

  @Test
  void coalescesDuplicateCleanupCommands() {
    QueuedExecutorService executor = new QueuedExecutorService();
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(
            new ContainerDRTargetTaskRegistry(), Duration.ofSeconds(1), null,
            executor, 1);
    DRCleanupStaleTargetContainerCommand command =
        new DRCleanupStaleTargetContainerCommand(1L, 7L);

    subject.handle(command, mock(OzoneContainer.class), null, null);
    subject.handle(command, mock(OzoneContainer.class), null, null);

    assertThat(executor.commands).hasSize(1);
    assertThat(subject.getQueuedCount()).isOne();
  }

  @Test
  void executorRejectionReleasesReservationForRetry() {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    ExecutorService executor = mock(ExecutorService.class);
    doThrow(new RejectedExecutionException("test"))
        .when(executor).execute(any(Runnable.class));
    DRCleanupStaleTargetContainerCommandHandler subject =
        new DRCleanupStaleTargetContainerCommandHandler(registry,
            Duration.ofSeconds(1), null, executor, 1);

    subject.handle(new DRCleanupStaleTargetContainerCommand(1L, 7L),
        mock(OzoneContainer.class), null, null);

    assertThat(subject.getQueuedCount()).isZero();
    assertThat(registry.isCleanupInProgress(1L)).isFalse();
    assertThat(registry.isInvalidStartEpoch(1L, 7L)).isFalse();
  }

  @Test
  void commandRoundTripsThroughProto() {
    DRCleanupStaleTargetContainerCommand command =
        new DRCleanupStaleTargetContainerCommand(1L, 7L);

    DRCleanupStaleTargetContainerCommand roundTrip =
        DRCleanupStaleTargetContainerCommand.getFromProtobuf(
            command.getProto());

    assertThat(roundTrip.getContainerID()).isEqualTo(1L);
    assertThat(roundTrip.getAssignmentEpoch()).isEqualTo(7L);
    assertThat(roundTrip.getType())
        .isEqualTo(SCMCommandProto.Type.drCleanupStaleTargetContainerCommand);
  }

  static KeyValueContainer mockContainer(boolean drReplica,
      long assignmentEpoch) {
    KeyValueContainerData containerData = mock(KeyValueContainerData.class);
    when(containerData.isDrReplica()).thenReturn(drReplica);
    when(containerData.getDrAssignmentEpoch()).thenReturn(assignmentEpoch);
    KeyValueContainer container = mock(KeyValueContainer.class);
    when(container.getContainerData()).thenReturn(containerData);
    return container;
  }

  private static ContainerReplicaProto containerReport(boolean drReplica,
      long assignmentEpoch) {
    return ContainerReplicaProto.newBuilder()
        .setContainerID(1L)
        .setState(ContainerReplicaProto.State.CLOSED)
        .setIsDRReplica(drReplica)
        .setDrAssignmentEpoch(assignmentEpoch)
        .build();
  }

  private static void assertDeletedReport(StateContext context,
      long assignmentEpoch) throws Exception {
    ArgumentCaptor<ContainerReplicaProto> captor =
        ArgumentCaptor.forClass(ContainerReplicaProto.class);
    verify(context, org.mockito.Mockito.atLeastOnce())
        .sendIncrementalContainerReport(captor.capture());
    assertThat(captor.getAllValues()).anySatisfy(report -> {
      assertThat(report.getState())
          .isEqualTo(ContainerReplicaProto.State.DELETED);
      assertThat(report.getDrAssignmentEpoch())
          .isEqualTo(assignmentEpoch);
      assertThat(report.getDrEnabled()).isTrue();
    });
  }

  private static DRCleanupStaleTargetContainerCommandHandler subject() {
    return subject(new ContainerDRTargetTaskRegistry());
  }

  private static DRCleanupStaleTargetContainerCommandHandler subject(
      ContainerDRTargetTaskRegistry registry) {
    return new DRCleanupStaleTargetContainerCommandHandler(
        registry, Duration.ofSeconds(1), null,
        MoreExecutors.newDirectExecutorService(), 1);
  }

  private static final class RecordingTask implements ContainerDRTask {
    private final long containerID;
    private final long assignmentEpoch;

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
    }

    @Override
    public void run() {
    }
  }

  private static final class QueuedExecutorService
      extends AbstractExecutorService {
    private final List<Runnable> commands = new ArrayList<>();
    private boolean shutdown;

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
