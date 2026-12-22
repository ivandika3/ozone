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

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableRate;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.statemachine.SCMConnectionManager;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.statemachine.commandhandler.CommandHandler;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Deletes a stale DR target container only if it still belongs to the stale
 * assignment epoch that requested cleanup.
 */
public class DRCleanupStaleTargetContainerCommandHandler
    implements CommandHandler {
  private static final Logger LOG =
      LoggerFactory.getLogger(DRCleanupStaleTargetContainerCommandHandler.class);

  private final ContainerDRTargetTaskRegistry taskRegistry;
  private final Duration taskStopTimeout;
  private final ContainerDRMetrics metrics;
  private final ExecutorService executor;
  private final int maxQueueSize;
  private final AtomicInteger queuedCount = new AtomicInteger();
  private final AtomicInteger invocationCount = new AtomicInteger();
  private final MutableRate opsLatencyMs;

  public DRCleanupStaleTargetContainerCommandHandler(
      ContainerDRTargetTaskRegistry taskRegistry, Duration taskStopTimeout,
      ContainerDRMetrics metrics, ExecutorService executor, int queueSize) {
    this.taskRegistry = taskRegistry;
    this.taskStopTimeout = taskStopTimeout;
    this.metrics = metrics;
    this.executor = executor;
    this.maxQueueSize = queueSize;
    MetricsRegistry registry = new MetricsRegistry(
        DRCleanupStaleTargetContainerCommandHandler.class.getSimpleName());
    this.opsLatencyMs = registry.newRate(SCMCommandProto.Type.drCleanupStaleTargetContainerCommand + "Ms");
  }

  @Override
  public void handle(SCMCommand<?> command, OzoneContainer ozoneContainer,
      StateContext context, SCMConnectionManager connectionManager) {
    DRCleanupStaleTargetContainerCommand cleanupCommand =
        (DRCleanupStaleTargetContainerCommand)command;
    ContainerDRTargetTaskRegistry.CleanupReservation reservation =
        taskRegistry.beginCleanup(cleanupCommand.getContainerID(),
            cleanupCommand.getAssignmentEpoch());
    if (reservation == null) {
      LOG.info("Stale DR target cleanup deferred for container {} epoch {} " +
              "because another target operation is active",
          cleanupCommand.getContainerID(), cleanupCommand.getAssignmentEpoch());
      return;
    }
    queuedCount.incrementAndGet();
    try {
      executor.execute(() -> {
        queuedCount.decrementAndGet();
        invocationCount.incrementAndGet();
        long startTime = Time.monotonicNow();
        boolean completed = false;
        try {
          completed = cleanupTarget(cleanupCommand, reservation,
              ozoneContainer, context);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          LOG.warn("Interrupted while stopping stale DR target task for " +
                  "container {} epoch {}",
              cleanupCommand.getContainerID(),
              cleanupCommand.getAssignmentEpoch());
        } catch (Exception e) {
          LOG.warn("Unable to cleanup stale DR target container {} epoch {}",
              cleanupCommand.getContainerID(),
              cleanupCommand.getAssignmentEpoch(), e);
        } finally {
          opsLatencyMs.add(Time.monotonicNow() - startTime);
          taskRegistry.endCleanup(reservation, completed);
        }
      });
    } catch (RejectedExecutionException e) {
      queuedCount.decrementAndGet();
      taskRegistry.endCleanup(reservation, false);
      LOG.warn("Stale DR target cleanup command for container {} epoch {} " +
              "was rejected by the executor (queue capacity {})",
          cleanupCommand.getContainerID(), cleanupCommand.getAssignmentEpoch(),
          maxQueueSize, e);
    }
  }

  private boolean cleanupTarget(DRCleanupStaleTargetContainerCommand command,
      ContainerDRTargetTaskRegistry.CleanupReservation reservation,
      OzoneContainer ozoneContainer, StateContext context) throws Exception {
    ContainerDRTargetTaskRegistry.ActiveTask activeTask =
        reservation.getActiveTask();
    boolean differentEpochTaskActive = activeTask != null &&
        activeTask.getAssignmentEpoch() != command.getAssignmentEpoch();
    if (activeTask != null && !differentEpochTaskActive) {
      activeTask.cancel();
      if (!activeTask.await(taskStopTimeout)) {
        LOG.warn("Timed out after {} waiting for DR target task for container " +
                "{} epoch {} to stop; leaving the container for SCM retry",
            taskStopTimeout, command.getContainerID(),
            command.getAssignmentEpoch());
        return false;
      }
    }

    Container<?> container = ozoneContainer.getController()
        .getContainer(command.getContainerID());
    if (container == null) {
      completeCleanup(command, context, true);
      return true;
    }
    if (!(container instanceof KeyValueContainer)) {
      LOG.warn("Stale DR target cleanup skipped for non-KeyValue container {} epoch {}",
          command.getContainerID(), command.getAssignmentEpoch());
      if (context != null) {
        context.sendIncrementalContainerReport(container.getContainerReport());
      }
      completeCleanup(command, context, true);
      return true;
    }

    KeyValueContainer keyValueContainer = (KeyValueContainer)container;
    ContainerReplicaProto report = null;
    boolean deleted = false;
    boolean matchingReplicaAbsent = false;
    keyValueContainer.writeLockInterruptibly();
    try {
      Container<?> current = ozoneContainer.getController()
          .getContainer(command.getContainerID());
      if (current != container) {
        if (current == null) {
          deleted = true;
        } else {
          report = current.getContainerReport();
          matchingReplicaAbsent = !report.getIsDRReplica() ||
              report.getDrAssignmentEpoch() != command.getAssignmentEpoch();
        }
      } else {
        KeyValueContainerData data = keyValueContainer.getContainerData();
        if (!data.isDrReplica()) {
          LOG.info("Stale DR target cleanup skipped for normal container {} " +
                  "epoch {}",
              command.getContainerID(), command.getAssignmentEpoch());
          report = keyValueContainer.getContainerReport();
          matchingReplicaAbsent = true;
        } else if (data.getDrAssignmentEpoch() !=
            command.getAssignmentEpoch()) {
          LOG.info("Stale DR target cleanup skipped for container {} epoch " +
                  "{} due to local epoch {}",
              command.getContainerID(), command.getAssignmentEpoch(),
              data.getDrAssignmentEpoch());
          report = keyValueContainer.getContainerReport();
          matchingReplicaAbsent = true;
        } else if (differentEpochTaskActive) {
          report = keyValueContainer.getContainerReport();
        } else {
          ozoneContainer.getController().deleteContainer(
              command.getContainerID(), true);
          current = ozoneContainer.getController()
              .getContainer(command.getContainerID());
          if (current == null) {
            deleted = true;
          } else {
            report = current.getContainerReport();
            matchingReplicaAbsent = !report.getIsDRReplica() ||
                report.getDrAssignmentEpoch() != command.getAssignmentEpoch();
          }
        }
      }
    } finally {
      keyValueContainer.writeUnlock();
    }

    if (deleted) {
      completeCleanup(command, context, false);
      return true;
    }
    if (report != null) {
      if (context != null) {
        context.sendIncrementalContainerReport(report);
      }
    }
    if (matchingReplicaAbsent) {
      completeCleanup(command, context, true);
      return true;
    }
    return false;
  }

  private void completeCleanup(DRCleanupStaleTargetContainerCommand command,
      StateContext context, boolean matchingReplicaAlreadyAbsent)
      throws Exception {
    sendDeletedReport(command.getContainerID(),
        command.getAssignmentEpoch(), context);
    cleanupCompleted();
    LOG.info("Stale DR target cleanup completed for container {} epoch {}{}",
        command.getContainerID(), command.getAssignmentEpoch(),
        matchingReplicaAlreadyAbsent ? " (matching replica already absent)" : "");
  }

  private void cleanupCompleted() {
    if (metrics != null) {
      metrics.incrCompletedStaleTargetCleanups();
    }
  }

  private static void sendDeletedReport(long containerID,
      long assignmentEpoch, StateContext context) throws Exception {
    if (context == null) {
      return;
    }
    ContainerReplicaProto report = ContainerReplicaProto.newBuilder()
        .setContainerID(containerID)
        .setState(ContainerReplicaProto.State.DELETED)
        .setDrEnabled(true)
        .setIsDRReplica(true)
        .setDrAssignmentEpoch(assignmentEpoch)
        .build();
    context.sendIncrementalContainerReport(report);
  }

  @Override
  public SCMCommandProto.Type getCommandType() {
    return SCMCommandProto.Type.drCleanupStaleTargetContainerCommand;
  }

  @Override
  public int getInvocationCount() {
    return invocationCount.get();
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
    return queuedCount.get();
  }

}
