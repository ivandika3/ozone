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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableRate;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.statemachine.SCMConnectionManager;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.statemachine.commandhandler.CommandHandler;
import org.apache.hadoop.ozone.container.common.utils.ContainerLogger;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueHandler;
import org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles SCM assignments for target-pull DR replication.
 */
public class DRStartTargetContainerReplicationCommandHandler
    implements CommandHandler {
  private static final Logger LOG =
      LoggerFactory.getLogger(
          DRStartTargetContainerReplicationCommandHandler.class);

  private final ContainerDRTargetTaskRegistry taskRegistry;
  private final TaskFactory taskFactory;
  private final Executor executor;
  private final ExecutorService applyExecutor;
  private final int applyParallelism;
  private final ContainerDRMetrics metrics;
  private final Object lifecycleLock = new Object();
  // Guarded by lifecycleLock.
  private final Set<StartTask> startTasks = new HashSet<>();
  // Guarded by lifecycleLock.
  private boolean stopped;
  private int invocationCount;
  private final MutableRate opsLatencyMs;

  public DRStartTargetContainerReplicationCommandHandler(ConfigurationSource conf,
      ContainerDRMetrics metrics, CertificateClient certClient,
      String threadNamePrefix, ContainerDRTargetTaskRegistry taskRegistry,
      ContainerDRReplicationConfig drConfig) {
    this.executor = createExecutor(drConfig, threadNamePrefix);
    this.applyExecutor = createApplyExecutor(drConfig, threadNamePrefix);
    this.applyParallelism = drConfig.getApplyParallelism();
    this.taskFactory = defaultTaskFactory(conf, certClient, metrics,
        applyExecutor, drConfig);
    this.metrics = metrics;
    this.taskRegistry = taskRegistry;
    MetricsRegistry registry = new MetricsRegistry(
        DRStartTargetContainerReplicationCommandHandler.class.getSimpleName());
    this.opsLatencyMs = registry.newRate(SCMCommandProto.Type.drStartTargetContainerReplicationCommand + "Ms");
  }

  DRStartTargetContainerReplicationCommandHandler(ConfigurationSource conf,
      TaskFactory taskFactory, Executor executor) {
    this(conf, taskFactory, executor, null);
  }

  DRStartTargetContainerReplicationCommandHandler(ConfigurationSource conf,
      TaskFactory taskFactory, Executor executor, ContainerDRMetrics metrics) {
    this(conf, taskFactory, executor, metrics,
        new ContainerDRTargetTaskRegistry());
  }

  DRStartTargetContainerReplicationCommandHandler(ConfigurationSource conf,
      TaskFactory taskFactory, Executor executor, ContainerDRMetrics metrics,
      ContainerDRTargetTaskRegistry taskRegistry) {
    this.taskFactory = taskFactory;
    this.executor = executor;
    this.applyExecutor = null;
    this.applyParallelism = 0;
    this.metrics = metrics;
    this.taskRegistry = taskRegistry;
    MetricsRegistry registry = new MetricsRegistry(
        DRStartTargetContainerReplicationCommandHandler.class.getSimpleName());
    this.opsLatencyMs = registry.newRate(SCMCommandProto.Type.drStartTargetContainerReplicationCommand + "Ms");
  }

  @Override
  public void handle(SCMCommand<?> command, OzoneContainer container,
      StateContext context, SCMConnectionManager connectionManager) {
    long startTime = Time.monotonicNow();
    invocationCount++;
    try {
      DRStartTargetContainerReplicationCommand drCommand =
          (DRStartTargetContainerReplicationCommand) command;
      LOG.info("Handling DR target replication command for container {} epoch {}",
          drCommand.getContainerID(), drCommand.getAssignmentEpoch());
      long containerID = drCommand.getContainerID();
      ContainerDRTargetTaskRegistry.StartReservation reservation =
          taskRegistry.beginStart(containerID, drCommand.getAssignmentEpoch());
      if (reservation == null) {
        LOG.debug("Ignoring DR assignment for container {} epoch {} because " +
                "the start is invalid or another target operation is active",
            containerID, drCommand.getAssignmentEpoch());
        return;
      }
      StartTask startTask = new StartTask(drCommand, container, context,
          reservation);
      synchronized (lifecycleLock) {
        if (stopped) {
          taskRegistry.endStart(reservation);
          LOG.debug("Ignoring DR assignment for container {} epoch {} because " +
                  "the command handler is stopped",
              containerID, drCommand.getAssignmentEpoch());
          return;
        }
        startTasks.add(startTask);
      }
      try {
        executor.execute(startTask);
      } catch (RejectedExecutionException ex) {
        startTask.cancel();
        LOG.warn("DR target task for container {} epoch {} is rejected " +
            "as the command queue reached max size.",
            containerID, drCommand.getAssignmentEpoch());
        return;
      }
      LOG.info("Submitted DR target task for container {} epoch {}",
          containerID, drCommand.getAssignmentEpoch());
    } finally {
      opsLatencyMs.add(Time.monotonicNow() - startTime);
      updateMetrics();
    }
  }

  private void updateMetrics() {
    if (metrics != null) {
      metrics.setActiveStreams(taskRegistry.size());
      metrics.setQueuedTasks(getQueuedCount());
    }
  }

  private void removeStartTask(StartTask startTask) {
    synchronized (lifecycleLock) {
      startTasks.remove(startTask);
    }
  }

  private void cancelStartTask(StartTask startTask) {
    try {
      startTask.cancel();
    } catch (RuntimeException ex) {
      LOG.warn("Failed to cancel DR target task for container {} epoch {}",
          startTask.command.getContainerID(),
          startTask.command.getAssignmentEpoch(), ex);
    }
  }

  private final class StartTask implements Runnable {
    private final DRStartTargetContainerReplicationCommand command;
    private final OzoneContainer container;
    private final StateContext context;
    private final ContainerDRTargetTaskRegistry.StartReservation reservation;
    // Guarded by this.
    private boolean started;
    // Guarded by this.
    private boolean cancelled;
    // Guarded by this.
    private boolean completed;
    // Guarded by this.
    private ContainerDRTargetTaskRegistry.ActiveTask activeTask;

    private StartTask(DRStartTargetContainerReplicationCommand command,
        OzoneContainer container, StateContext context,
        ContainerDRTargetTaskRegistry.StartReservation reservation) {
      this.command = command;
      this.container = container;
      this.context = context;
      this.reservation = reservation;
    }

    @Override
    public void run() {
      synchronized (this) {
        if (completed) {
          return;
        }
        started = true;
      }
      updateMetrics();
      try {
        ContainerDRTask delegate = taskFactory.create(command, container,
            context);
        if (delegate == null) {
          LOG.debug("Ignoring DR target replication command for container {} " +
                  "epoch {} since no task was created",
              command.getContainerID(), command.getAssignmentEpoch());
          return;
        }
        boolean shouldRun;
        synchronized (this) {
          shouldRun = !cancelled;
          if (shouldRun) {
            activeTask = taskRegistry.register(reservation, delegate);
          }
        }
        updateMetrics();
        if (!shouldRun) {
          delegate.cancel();
          return;
        }
        delegate.run();
      } finally {
        complete();
      }
    }

    private void cancel() {
      ContainerDRTargetTaskRegistry.ActiveTask taskToCancel;
      boolean completeWithoutStarting;
      synchronized (this) {
        if (completed) {
          return;
        }
        cancelled = true;
        taskToCancel = activeTask;
        completeWithoutStarting = !started;
        if (completeWithoutStarting) {
          completed = true;
        }
      }
      if (completeWithoutStarting) {
        taskRegistry.endStart(reservation);
        removeStartTask(this);
        updateMetrics();
      } else if (taskToCancel != null) {
        taskToCancel.cancel();
      }
    }

    private void complete() {
      ContainerDRTargetTaskRegistry.ActiveTask completedTask;
      synchronized (this) {
        if (completed) {
          return;
        }
        completed = true;
        completedTask = activeTask;
      }
      if (completedTask != null) {
        completedTask.finished();
        taskRegistry.remove(completedTask);
      }
      taskRegistry.endStart(reservation);
      removeStartTask(this);
      updateMetrics();
    }
  }

  @Override
  public SCMCommandProto.Type getCommandType() {
    return SCMCommandProto.Type.drStartTargetContainerReplicationCommand;
  }

  @Override
  public int getInvocationCount() {
    return invocationCount;
  }

  @Override
  public long getAverageRunTime() {
    return (long) opsLatencyMs.lastStat().mean();
  }

  @Override
  public long getTotalRunTime() {
    return (long) opsLatencyMs.lastStat().total();
  }

  @Override
  public int getQueuedCount() {
    if (executor instanceof ThreadPoolExecutor) {
      return ((ThreadPoolExecutor) executor).getQueue().size();
    }
    return 0;
  }

  public void reconfigureMaxStreams(int maxStreams) {
    if (maxStreams <= 0) {
      LOG.warn("DR stream pool size cannot be resized to {}", maxStreams);
      return;
    }
    resizeExecutor(executor, maxStreams, "DR stream");
    if (applyExecutor instanceof ThreadPoolExecutor) {
      int maxApplyThreads = maxStreams * applyParallelism;
      ((ThreadPoolExecutor) applyExecutor)
          .setMaximumPoolSize(maxApplyThreads);
    }
  }

  private static void resizeExecutor(Executor executor, int size,
      String executorName) {
    if (executor instanceof ThreadPoolExecutor) {
      ThreadPoolExecutor pool = (ThreadPoolExecutor) executor;
      int currentCorePoolSize = pool.getCorePoolSize();
      if (size > currentCorePoolSize) {
        LOG.info("{} pool size has been increased from {} to {}", executorName,
            currentCorePoolSize, size);
        pool.setMaximumPoolSize(size);
        pool.setCorePoolSize(size);
      } else if (size < currentCorePoolSize) {
        LOG.info("{} pool size has been reduced from {} to {}", executorName,
            currentCorePoolSize, size);
        pool.setCorePoolSize(size);
        pool.setMaximumPoolSize(size);
      }
    }
  }

  @Override
  public void stop() {
    List<StartTask> tasks;
    synchronized (lifecycleLock) {
      stopped = true;
      tasks = new ArrayList<>(startTasks);
    }
    tasks.forEach(this::cancelStartTask);
    if (executor instanceof ThreadPoolExecutor) {
      for (Runnable queuedTask :
          ((ThreadPoolExecutor) executor).shutdownNow()) {
        if (queuedTask instanceof StartTask) {
          cancelStartTask((StartTask) queuedTask);
        }
      }
    }
    if (applyExecutor != null) {
      applyExecutor.shutdownNow();
    }
  }

  interface TaskFactory {
    /**
     * Create a Container DR task which implements the DR replication.
     * @param command command
     * @param container container
     * @param context context
     * @return Container DR task, or null if command validation fails.
     */
    ContainerDRTask create(DRStartTargetContainerReplicationCommand command,
        OzoneContainer container, StateContext context);
  }

  @VisibleForTesting
  static TaskFactory defaultTaskFactory(ConfigurationSource conf,
      CertificateClient certClient, ContainerDRMetrics metrics,
      Executor applyExecutor, ContainerDRReplicationConfig drConfig) {
    GrpcReplicationClient.initializeClientStack();
    return (command, container, context) -> {
      Container<?> target =
          getOrCreateCompatibleTargetContainer(command, container);
      if (target == null) {
        return new RejectedDRTargetTask(command,
                new StateContextContainerDRProgressReporter(context),
                ContainerDRTargetTask.State.REASSIGNMENT_REQUIRED,
                "TARGET_CONTAINER_EXISTS");
      }
      final ContainerDRApplyManager applyManager;
      if (target instanceof KeyValueContainer) {
        ContainerDRBlockFetchScheduler blockFetchScheduler =
            new ContainerDRBlockFetchScheduler(
                new ContainerDRGrpcBlockStream(conf, certClient),
                drConfig.getMaxBlockResponseBytes(),
                drConfig.getBlockFetchAttemptTimeout(),
                drConfig.getBlockFetchTimeout());
        final KeyValueHandler keyValueHandler =
            (KeyValueHandler) container.getDispatcher().getHandler(
                ContainerProtos.ContainerType.KeyValueContainer);
        final ChunkManager chunkManager = keyValueHandler.getChunkManager();
        applyManager = new ContainerDRApplyManager(
            (KeyValueContainer)target, command.getAssignmentEpoch(),
            blockFetchScheduler, chunkManager,
            new ContainerDRApplyManager.ApplyOptions(
                applyExecutor, drConfig.getApplyParallelism()));
      } else {
        throw new IllegalStateException(
            "The target container type is not KeyValueContainer");
      }
      ContainerDRDeltaPuller deltaPuller =
          new ContainerDRGrpcDeltaPuller(conf, certClient, drConfig);
      return new ContainerDRTargetTask(command, applyManager, deltaPuller,
          new StateContextContainerDRProgressReporter(context), metrics);
    };
  }

  static Container<?> getOrCreateCompatibleTargetContainer(
      DRStartTargetContainerReplicationCommand command,
      OzoneContainer container) {
    Container<?> target = container.getController()
        .getContainer(command.getContainerID());
    if (hasConflictingTargetContainer(target, command.getAssignmentEpoch())) {
      LOG.warn("Encountered a conflicting container {} with assignmentEpoch {} and drReplica {}",
              command.getContainerID(), target.getContainerData().getDrAssignmentEpoch(),
              target.getContainerData().isDrReplica());
      return null;
    }
    if (target != null) {
      return target;
    }
    TargetContainerResult created =
        createOpenDRTargetContainer(command, container, command.getAssignmentEpoch());
    if (!created.isNewContainer() &&
        hasConflictingTargetContainer(created.getContainer(),
            command.getAssignmentEpoch())) {
      return null;
    }
    return created.getContainer();
  }

  static boolean hasConflictingTargetContainer(Container<?> target,
      long assignmentEpoch) {
    if (target == null) {
      return false;
    }
    if (!(target instanceof KeyValueContainer)) {
      return true;
    }
    KeyValueContainer keyValueContainer = (KeyValueContainer)target;
    return !keyValueContainer.getContainerData().isDrEnabled() ||
        !keyValueContainer.getContainerData().isDrReplica() ||
        keyValueContainer.getContainerData().getDrAssignmentEpoch() !=
            assignmentEpoch;
  }

  private static final class RejectedDRTargetTask implements ContainerDRTask {
    private final DRStartTargetContainerReplicationCommand command;
    private final ContainerDRProgressReporter reporter;
    private final ContainerDRTargetTask.State state;
    private final String message;
    private volatile boolean cancelled;

    private RejectedDRTargetTask(DRStartTargetContainerReplicationCommand command,
        ContainerDRProgressReporter reporter, ContainerDRTargetTask.State state,
        String message) {
      this.command = command;
      this.reporter = reporter;
      this.state = state;
      this.message = message;
    }

    @Override
    public long getContainerID() {
      return command.getContainerID();
    }

    @Override
    public long getAssignmentEpoch() {
      return command.getAssignmentEpoch();
    }

    @Override
    public void cancel() {
      cancelled = true;
    }

    @Override
    public void run() {
      if (!cancelled) {
        reporter.report(command, 0L,
            0L, 0L, 0L, state, message);
      }
    }
  }

  @VisibleForTesting
  static TargetContainerResult createOpenDRTargetContainer(
      DRStartTargetContainerReplicationCommand command, OzoneContainer container,
      long assignmentEpoch) {
    ContainerProtos.CreateContainerRequestProto createContainer =
        ContainerProtos.CreateContainerRequestProto.newBuilder()
            .setContainerType(ContainerProtos.ContainerType.KeyValueContainer)
            .setState(ContainerProtos.ContainerDataProto.State.OPEN)
            .setDrEnabled(true)
            .setDrReplica(true)
            .setDrAssignmentEpoch(assignmentEpoch)
            .build();
    ContainerProtos.ContainerCommandRequestProto request =
        ContainerProtos.ContainerCommandRequestProto.newBuilder()
            .setCmdType(ContainerProtos.Type.CreateContainer)
            .setContainerID(command.getContainerID())
            .setCreateContainer(createContainer)
            .setPipelineID(UUID.randomUUID().toString())
            .setDatanodeUuid(command.getTarget().getUuidString())
            .setTraceID("dr-create-" + command.getContainerID())
            .build();
    ContainerProtos.ContainerCommandResponseProto response =
        container.getDispatcher().dispatch(request, null);
    if (response.getResult() != ContainerProtos.Result.SUCCESS &&
        response.getResult() != ContainerProtos.Result.CONTAINER_ALREADY_EXISTS) {
      throw new IllegalStateException("Failed to create DR target container " +
          command.getContainerID() + ": " + response.getResult() + " " +
          response.getMessage());
    }
    Container<?> drContainer = container.getController().getContainer(command.getContainerID());
    ContainerLogger.logDrMarked(drContainer.getContainerData(), assignmentEpoch);
    return new TargetContainerResult(
        drContainer,
        response.getResult() == ContainerProtos.Result.SUCCESS);
  }

  private static final class TargetContainerResult {
    private final Container<?> container;
    private final boolean newContainer;

    private TargetContainerResult(Container<?> container,
        boolean newContainer) {
      this.container = container;
      this.newContainer = newContainer;
    }

    private Container<?> getContainer() {
      return container;
    }

    private boolean isNewContainer() {
      return newContainer;
    }
  }

  private static Executor createExecutor(ContainerDRReplicationConfig drConfig,
      String threadNamePrefix) {
    return new ThreadPoolExecutor(
        drConfig.getMaxStreams(),
        drConfig.getMaxStreams(),
        0L,
        TimeUnit.MILLISECONDS,
        new LinkedBlockingQueue<>(drConfig.getQueueLimit()),
        new ThreadFactoryBuilder()
            .setNameFormat(threadNamePrefix + "DRReplicationThread-%d")
            .build(),
        new ThreadPoolExecutor.AbortPolicy());
  }

  private static ExecutorService createApplyExecutor(
      ContainerDRReplicationConfig drConfig, String threadNamePrefix) {
    int maxApplyThreads =
        drConfig.getMaxStreams() * drConfig.getApplyParallelism();
    ThreadPoolExecutor executor = new ThreadPoolExecutor(
        0,
        maxApplyThreads,
        60L,
        TimeUnit.SECONDS,
        new SynchronousQueue<>(),
        new ThreadFactoryBuilder()
            .setNameFormat(threadNamePrefix + "DRApplyThread-%d")
            .build(),
        new CallerRunsUnlessShutdownPolicy());
    executor.allowCoreThreadTimeOut(true);
    return executor;
  }

  private static final class CallerRunsUnlessShutdownPolicy
      extends ThreadPoolExecutor.CallerRunsPolicy {
    @Override
    public void rejectedExecution(Runnable r, ThreadPoolExecutor executor) {
      if (executor.isShutdown()) {
        throw new RejectedExecutionException(
            "DR apply executor has been shut down");
      }
      super.rejectedExecution(r, executor);
    }
  }
}
