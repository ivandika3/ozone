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

import static org.apache.hadoop.ozone.OzoneConsts.GB;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.protobuf.Message;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.ContainerCommandResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.CreateContainerRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Type;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.hdds.scm.net.HostAndPort;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.ContainerDispatcher;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeStateMachine;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.utils.ContainerLogger;
import org.apache.hadoop.ozone.container.dr.DRStartTargetContainerReplicationCommandHandler.TaskFactory;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests target-side DR command assignment handling.
 */
class TestDRStartTargetContainerReplicationCommandHandler {
  private static final HostAndPort SCM = new HostAndPort("scm", 9860);

  @Test
  void startsTaskForNewAssignment() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, Runnable::run);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(factory.tasks).hasSize(1);
    assertThat(factory.tasks.get(0).runCount).isEqualTo(1);
    assertThat(subject.getQueuedCount()).isZero();
    assertThat(subject.getCommandType())
        .isEqualTo(SCMCommandProto.Type.drStartTargetContainerReplicationCommand);
  }

  @Test
  void usesResolvedReplicationConfig() {
    OzoneConfiguration conf = mock(OzoneConfiguration.class);
    ContainerDRReplicationConfig drConfig =
        new ContainerDRReplicationConfig();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            conf, null, null, "test-", new ContainerDRTargetTaskRegistry(),
            drConfig);

    subject.stop();

    verify(conf, never()).getObject(ContainerDRReplicationConfig.class);
  }

  @Test
  void ignoresAdditionalAssignmentWhileStartIsQueued() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    QueuingExecutor executor = new QueuingExecutor();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, executor);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    subject.handle(command(1L, 8L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(factory.tasks).isEmpty();
    assertThat(executor.commands).hasSize(1);
    executor.commands.remove(0).run();
    assertThat(factory.tasks).singleElement()
        .satisfies(task -> assertThat(task.cancelled).isFalse());
  }

  @Test
  void ignoresAssignmentBlockedByCompletedCleanup() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    QueuingExecutor executor = new QueuingExecutor();
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    ContainerDRTargetTaskRegistry.CleanupReservation cleanup =
        registry.beginCleanup(1L, 7L);
    registry.endCleanup(cleanup, true);
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, executor, null, registry);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(factory.tasks).isEmpty();
    assertThat(executor.commands).isEmpty();
  }

  @Test
  void ignoresAssignmentWhileCleanupIsInProgress() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    ContainerDRTargetTaskRegistry.CleanupReservation cleanup =
        registry.beginCleanup(1L, 7L);
    try {
      DRStartTargetContainerReplicationCommandHandler subject =
          new DRStartTargetContainerReplicationCommandHandler(
              new OzoneConfiguration(), factory, Runnable::run, null,
              registry);

      subject.handle(command(1L, 8L), mock(OzoneContainer.class),
          mock(StateContext.class), null);

      assertThat(factory.tasks).isEmpty();
    } finally {
      registry.endCleanup(cleanup, false);
    }
  }

  @Test
  void executorRejectionReleasesStartWithoutCreatingTask() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    QueuingExecutor executor = new QueuingExecutor();
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, executor, null, registry);

    executor.reject = true;
    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(factory.tasks).isEmpty();
    assertThat(subject.getQueuedCount()).isZero();
    ContainerDRTargetTaskRegistry.StartReservation retry =
        registry.beginStart(1L, 7L);
    assertThat(retry).isNotNull();
    registry.endStart(retry);
  }

  @Test
  void taskCreationRunsOnTargetTaskExecutor() {
    AtomicInteger createCount = new AtomicInteger();
    QueuingExecutor executor = new QueuingExecutor();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), (command, container, context) -> {
              createCount.incrementAndGet();
              return new RecordingTask(command.getContainerID(),
                  command.getAssignmentEpoch());
            }, executor);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(createCount).hasValue(0);
    assertThat(executor.commands).hasSize(1);
    executor.commands.remove(0).run();
    assertThat(createCount).hasValue(1);
  }

  @Test
  void refreshesActiveStreamMetricAfterTaskRegistration() {
    ContainerDRMetrics metrics = mock(ContainerDRMetrics.class);
    QueuingExecutor executor = new QueuingExecutor();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), new RecordingTaskFactory(), executor,
            metrics);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    executor.commands.remove(0).run();

    verify(metrics).setActiveStreams(1L);
  }

  @Test
  void taskCreationDoesNotBlockUnrelatedContainerCoordination()
      throws Exception {
    CountDownLatch creationStarted = new CountDownLatch(1);
    CountDownLatch releaseCreation = new CountDownLatch(1);
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    TaskFactory factory = (command, container, context) -> {
      creationStarted.countDown();
      try {
        assertThat(releaseCreation.await(5, TimeUnit.SECONDS)).isTrue();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError(e);
      }
      return new RecordingTask(command.getContainerID(),
          command.getAssignmentEpoch());
    };
    ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L,
        TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, executor, null, registry);
    try {
      subject.handle(command(1L, 7L), mock(OzoneContainer.class),
          mock(StateContext.class), null);
      assertThat(creationStarted.await(5, TimeUnit.SECONDS)).isTrue();

      ContainerDRTargetTaskRegistry.CleanupReservation cleanup =
          registry.beginCleanup(2L, 7L);
      assertThat(cleanup).isNotNull();
      assertThat(registry.beginCleanup(1L, 7L)).isNull();
      registry.endCleanup(cleanup, false);

      releaseCreation.countDown();
    } finally {
      releaseCreation.countDown();
      subject.stop();
    }
  }

  @Test
  void stopCancelsTaskCreatedAfterShutdownStarts() throws Exception {
    CountDownLatch creationStarted = new CountDownLatch(1);
    CountDownLatch releaseCreation = new CountDownLatch(1);
    RecordingTask task = new RecordingTask(1L, 7L);
    TaskFactory factory = (command, container, context) -> {
      creationStarted.countDown();
      boolean interrupted = false;
      while (true) {
        try {
          releaseCreation.await();
          break;
        } catch (InterruptedException ex) {
          interrupted = true;
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
      return task;
    };
    ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L,
        TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, executor, null, registry);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    assertThat(creationStarted.await(5, TimeUnit.SECONDS)).isTrue();
    subject.stop();
    releaseCreation.countDown();
    assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();

    assertThat(task.cancelled).isTrue();
    assertThat(task.runCount).isZero();
    assertThat(registry.get(1L)).isNull();
    ContainerDRTargetTaskRegistry.StartReservation retry =
        registry.beginStart(1L, 7L);
    assertThat(retry).isNotNull();
    registry.endStart(retry);
  }

  @Test
  void stopReleasesQueuedStartAndRejectsLaterCommands() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    QueuingExecutor executor = new QueuingExecutor();
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, executor, null, registry);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    assertThat(executor.commands).hasSize(1);
    subject.stop();
    executor.commands.remove(0).run();
    subject.handle(command(2L, 8L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(factory.tasks).isEmpty();
    assertThat(executor.commands).isEmpty();
    ContainerDRTargetTaskRegistry.StartReservation retry =
        registry.beginStart(1L, 7L);
    assertThat(retry).isNotNull();
    registry.endStart(retry);
  }

  @Test
  void ignoresCommandWhenTaskFactoryReturnsNull() {
    QueuingExecutor executor = new QueuingExecutor();
    AtomicInteger createCount = new AtomicInteger();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), (command, container, context) -> {
              createCount.incrementAndGet();
              return null;
            },
            executor);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    executor.commands.remove(0).run();
    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    executor.commands.remove(0).run();

    assertThat(createCount).hasValue(2);
    assertThat(executor.commands).isEmpty();
  }

  @Test
  void removesActiveTaskWhenTaskFinishes() {
    RecordingTaskFactory factory = new RecordingTaskFactory();
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), factory, Runnable::run);

    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);
    subject.handle(command(1L, 7L), mock(OzoneContainer.class),
        mock(StateContext.class), null);

    assertThat(factory.tasks).hasSize(2);
    assertThat(factory.tasks.get(0).cancelled).isFalse();
    assertThat(factory.tasks.get(1).cancelled).isFalse();
  }

  @Test
  void defaultTaskFactoryRejectsNonDRReplica() {
    OzoneConfiguration conf = new OzoneConfiguration();
    TaskFactory defaultTaskFactory = DRStartTargetContainerReplicationCommandHandler.defaultTaskFactory(
        conf, null, null, null, new ContainerDRReplicationConfig());
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);

    KeyValueContainerData nonDRContainerData = new KeyValueContainerData(1L,
        ContainerLayoutVersion.FILE_PER_BLOCK, GB,
        PipelineID.randomId().getId().toString(), null);
    Container nonDRContainer = new KeyValueContainer(nonDRContainerData, conf);

    when(controller.getContainer(1L)).thenReturn(nonDRContainer);
    when(ozoneContainer.getController()).thenReturn(controller);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    StateContext context = new StateContext(conf,
        DatanodeStateMachine.DatanodeStates.RUNNING,
        mock(DatanodeStateMachine.class), "");
    context.addEndpoint(SCM);
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(1L, source, target, 1L);
    ContainerDRTask task = defaultTaskFactory.create(command, ozoneContainer,
        context);

    assertThat(task).isNotNull();
    // Since the task is rejected, it should not create new container, but trigger a report
    task.run();

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getContainerID()).isEqualTo(1L);
    assertThat(report.getAssignmentEpoch()).isEqualTo(1L);
    assertThat(report.getStatus()).isEqualTo(
        DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED);
    assertThat(report.getFailureCode()).isEqualTo("TARGET_CONTAINER_EXISTS");
  }

  @Test
  public void testCreateOpenDrTargetWritesContainerLog() throws Exception {
    Configurator.setLevel(ContainerLogger.LOG_NAME, Level.INFO);
    GenericTestUtils.LogCapturer logCapturer =
        GenericTestUtils.LogCapturer.log4j2(ContainerLogger.LOG_NAME);
    logCapturer.clearOutput();
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    ContainerDispatcher containerDispatcher = mock(ContainerDispatcher.class);
    when(containerDispatcher.dispatch(any(), any()))
        .thenReturn(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.CreateContainer)
            .setResult(Result.SUCCESS).build());
    KeyValueContainerData drContainerData = new KeyValueContainerData(1L,
        ContainerLayoutVersion.FILE_PER_BLOCK, GB,
        PipelineID.randomId().getId().toString(), null);
    drContainerData.setDrReplica(true);
    drContainerData.setDrAssignmentEpoch(7L);
    Container drContainer = new KeyValueContainer(drContainerData, conf);
    when(controller.getContainer(1L)).thenReturn(drContainer);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(ozoneContainer.getDispatcher()).thenReturn(containerDispatcher);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(1L, source, target, 1L);
    DRStartTargetContainerReplicationCommandHandler.createOpenDRTargetContainer(command, ozoneContainer, 7L);
    String output = logCapturer.getOutput();
    assertTrue(output.contains("Event=DR_MARKED"));
    assertTrue(output.contains("AssignmentEpoch=7"));
  }

  @Test
  void treatsNormalExistingContainerAsConflictingTarget() {
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    when(container.getContainerData()).thenReturn(data);
    when(data.isDrReplica()).thenReturn(false);

    assertThat(DRStartTargetContainerReplicationCommandHandler
        .hasConflictingTargetContainer(container, 7L)).isTrue();
  }

  @Test
  void acceptsExistingDrContainerOnlyForSameAssignmentEpoch() {
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    when(container.getContainerData()).thenReturn(data);
    when(data.isDrEnabled()).thenReturn(true);
    when(data.isDrReplica()).thenReturn(true);
    when(data.getDrAssignmentEpoch()).thenReturn(7L);

    assertThat(DRStartTargetContainerReplicationCommandHandler
        .hasConflictingTargetContainer(container, 7L)).isFalse();
    assertThat(DRStartTargetContainerReplicationCommandHandler
        .hasConflictingTargetContainer(container, 8L)).isTrue();
  }

  @Test
  void rejectsExistingDrContainerWithoutDrEnabled() {
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    when(container.getContainerData()).thenReturn(data);
    when(data.isDrReplica()).thenReturn(true);
    when(data.getDrAssignmentEpoch()).thenReturn(7L);

    assertThat(DRStartTargetContainerReplicationCommandHandler
        .hasConflictingTargetContainer(container, 7L)).isTrue();
  }

  @Test
  void rejectsContainerCreatedByRaceWhenItIsNotMatchingDrReplica() {
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    ContainerDispatcher dispatcher = mock(ContainerDispatcher.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(ozoneContainer.getDispatcher()).thenReturn(dispatcher);
    when(controller.getContainer(1L)).thenReturn(null, container);
    when(container.getContainerData()).thenReturn(data);
    when(data.isDrReplica()).thenReturn(false);
    when(dispatcher.dispatch(any(), any())).thenReturn(
        ContainerProtos.ContainerCommandResponseProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CreateContainer)
            .setResult(ContainerProtos.Result.CONTAINER_ALREADY_EXISTS)
            .build());

    assertThat(DRStartTargetContainerReplicationCommandHandler
        .getOrCreateCompatibleTargetContainer(command(1L, 7L),
            ozoneContainer)).isNull();
  }

  @Test
  void acceptsNewlyCreatedTargetContainerBeforeItIsMarkedAsDrReplica() {
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    ContainerDispatcher dispatcher = mock(ContainerDispatcher.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(ozoneContainer.getDispatcher()).thenReturn(dispatcher);
    when(controller.getContainer(1L)).thenReturn(null, container);
    when(container.getContainerData()).thenReturn(data);
    when(data.isDrReplica()).thenReturn(false);
    when(dispatcher.dispatch(any(), any())).thenReturn(
        ContainerProtos.ContainerCommandResponseProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CreateContainer)
            .setResult(ContainerProtos.Result.SUCCESS)
            .build());

    assertThat(DRStartTargetContainerReplicationCommandHandler
        .getOrCreateCompatibleTargetContainer(command(1L, 7L),
            ozoneContainer)).isSameAs(container);
  }

  @Test
  void createOpenDrTargetSetsDrFields() {
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    ContainerDispatcher containerDispatcher = mock(ContainerDispatcher.class);

    ArgumentCaptor<ContainerCommandRequestProto> captor =
        ArgumentCaptor.forClass(ContainerCommandRequestProto.class);
    when(containerDispatcher.dispatch(captor.capture(), any()))
        .thenReturn(ContainerCommandResponseProto.newBuilder()
            .setCmdType(Type.CreateContainer)
            .setResult(Result.SUCCESS).build());
    KeyValueContainerData drContainerData = new KeyValueContainerData(2L,
        ContainerLayoutVersion.FILE_PER_BLOCK, GB,
        PipelineID.randomId().getId().toString(), null);
    drContainerData.setDrReplica(true);
    drContainerData.setDrAssignmentEpoch(7L);
    Container drContainer = new KeyValueContainer(drContainerData, conf);
    when(controller.getContainer(2L)).thenReturn(drContainer);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(ozoneContainer.getDispatcher()).thenReturn(containerDispatcher);

    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(2L,
            Collections.singletonList(source), target, 1L);

    DRStartTargetContainerReplicationCommandHandler
        .createOpenDRTargetContainer(command, ozoneContainer, 7L);

    ContainerCommandRequestProto dispatched = captor.getValue();
    assertThat(dispatched.getCmdType()).isEqualTo(Type.CreateContainer);
    assertTrue(dispatched.hasCreateContainer());
    CreateContainerRequestProto createReq = dispatched.getCreateContainer();
    assertThat(createReq.getDrEnabled()).isTrue();
    assertThat(createReq.getDrReplica()).isTrue();
    assertThat(createReq.getDrAssignmentEpoch()).isEqualTo(7L);
  }

  @Test
  void commandProtoRoundtrip() {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    DRStartTargetContainerReplicationCommand original =
        new DRStartTargetContainerReplicationCommand(5L,
            Collections.singletonList(source), target, 3L);

    DRStartTargetContainerReplicationCommand deserialized =
        DRStartTargetContainerReplicationCommand.getFromProtobuf(
            original.getProto());

    assertThat(deserialized.getContainerID()).isEqualTo(5L);
    assertThat(deserialized.getAssignmentEpoch()).isEqualTo(3L);
    assertThat(deserialized.getSource().getID()).isEqualTo(source.getID());
    assertThat(deserialized.getTarget().getID()).isEqualTo(target.getID());
  }

  @Test
  void applyExecutorGrowsToBoundAndShrinksWhenIdle() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("hdds.datanode.dr.replication.streams.limit", 3);
    conf.setInt("hdds.datanode.dr.replication.apply.parallelism", 4);
    ContainerDRReplicationConfig drConfig =
        conf.getObject(ContainerDRReplicationConfig.class);

    java.lang.reflect.Method factory =
        DRStartTargetContainerReplicationCommandHandler.class
            .getDeclaredMethod("createApplyExecutor",
                ContainerDRReplicationConfig.class, String.class);
    factory.setAccessible(true);
    ExecutorService executor =
        (ExecutorService)factory.invoke(null, drConfig, "test-");

    try {
      ThreadPoolExecutor pool = (ThreadPoolExecutor)executor;
      assertThat(pool.getCorePoolSize()).isZero();
      assertThat(pool.getMaximumPoolSize()).isEqualTo(12);
      assertThat(pool.getKeepAliveTime(TimeUnit.SECONDS)).isEqualTo(60L);
      assertThat(pool.allowsCoreThreadTimeOut()).isTrue();
      assertThat(pool.getQueue()).isInstanceOf(SynchronousQueue.class);
      assertThat(pool.getRejectedExecutionHandler())
          .isInstanceOf(ThreadPoolExecutor.CallerRunsPolicy.class);
      executor.shutdownNow();
      assertThatThrownBy(() -> executor.execute(() -> { }))
          .isInstanceOf(RejectedExecutionException.class);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void reconfiguresStreamAndApplyExecutorLimits() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("hdds.datanode.dr.replication.streams.limit", 3);
    conf.setInt("hdds.datanode.dr.replication.apply.parallelism", 4);
    ContainerDRReplicationConfig drConfig =
        conf.getObject(ContainerDRReplicationConfig.class);
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            conf, null, null, "test-", new ContainerDRTargetTaskRegistry(),
            drConfig);

    try {
      subject.reconfigureMaxStreams(5);

      assertThat(threadPool(subject, "executor").getCorePoolSize())
          .isEqualTo(5);
      assertThat(threadPool(subject, "executor").getMaximumPoolSize())
          .isEqualTo(5);
      assertThat(threadPool(subject, "applyExecutor").getMaximumPoolSize())
          .isEqualTo(20);

      subject.reconfigureMaxStreams(2);

      assertThat(threadPool(subject, "executor").getCorePoolSize())
          .isEqualTo(2);
      assertThat(threadPool(subject, "executor").getMaximumPoolSize())
          .isEqualTo(2);
      assertThat(threadPool(subject, "applyExecutor").getMaximumPoolSize())
          .isEqualTo(8);
    } finally {
      subject.stop();
    }
  }

  @Test
  void reconfiguresInjectedStreamExecutorWithoutApplyExecutor() {
    ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L,
        TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    DRStartTargetContainerReplicationCommandHandler subject =
        new DRStartTargetContainerReplicationCommandHandler(
            new OzoneConfiguration(), (command, container, context) -> null,
            executor);

    try {
      subject.reconfigureMaxStreams(2);

      assertThat(executor.getCorePoolSize()).isEqualTo(2);
      assertThat(executor.getMaximumPoolSize()).isEqualTo(2);
    } finally {
      subject.stop();
    }
  }

  private static ThreadPoolExecutor threadPool(Object subject, String field)
      throws Exception {
    java.lang.reflect.Field executor = subject.getClass()
        .getDeclaredField(field);
    executor.setAccessible(true);
    return (ThreadPoolExecutor) executor.get(subject);
  }

  private static DRStartTargetContainerReplicationCommand command(long containerID,
      long epoch) {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID, source, target, epoch);
  }

  private static final class RecordingTaskFactory
      implements DRStartTargetContainerReplicationCommandHandler.TaskFactory {
    private final List<RecordingTask> tasks = new ArrayList<>();

    @Override
    public ContainerDRTask create(DRStartTargetContainerReplicationCommand command,
        OzoneContainer container, StateContext context) {
      RecordingTask task = new RecordingTask(command.getContainerID(),
          command.getAssignmentEpoch());
      tasks.add(task);
      return task;
    }
  }

  private static final class RecordingTask implements ContainerDRTask {
    private final long containerID;
    private final long assignmentEpoch;
    private int runCount;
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
      runCount++;
    }
  }

  private static final class QueuingExecutor implements Executor {
    private final List<Runnable> commands = new ArrayList<>();
    private boolean reject;

    @Override
    public void execute(Runnable command) {
      if (reject) {
        throw new RejectedExecutionException("full");
      }
      commands.add(command);
    }
  }
}
