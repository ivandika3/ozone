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
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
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
import org.apache.hadoop.ozone.protocol.commands.DRPromoteTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles DR target promotion into normal closed container identity.
 */
public class DRPromoteTargetContainerCommandHandler implements CommandHandler {
  private static final Logger LOG =
      LoggerFactory.getLogger(DRPromoteTargetContainerCommandHandler.class);

  private final ContainerDRTargetTaskRegistry taskRegistry;
  private final Duration taskStopTimeout;
  private final ExecutorService executor;
  private final int maxQueueSize;
  private final AtomicInteger queuedCount = new AtomicInteger();
  private final AtomicInteger invocationCount = new AtomicInteger();
  private final MutableRate opsLatencyMs;

  public DRPromoteTargetContainerCommandHandler(
      ContainerDRTargetTaskRegistry taskRegistry, Duration taskStopTimeout,
      ExecutorService executor, int maxQueueSize) {
    this.taskRegistry = taskRegistry;
    this.taskStopTimeout = taskStopTimeout;
    this.executor = executor;
    this.maxQueueSize = maxQueueSize;
    MetricsRegistry registry = new MetricsRegistry(
        DRPromoteTargetContainerCommandHandler.class.getSimpleName());
    this.opsLatencyMs = registry.newRate(SCMCommandProto.Type.drPromoteTargetContainerCommand + "Ms");
  }

  @Override
  public void handle(SCMCommand<?> command, OzoneContainer ozoneContainer,
      StateContext context, SCMConnectionManager connectionManager) {
    DRPromoteTargetContainerCommand promoteCommand =
        (DRPromoteTargetContainerCommand)command;
    ContainerDRTargetTaskRegistry.PromotionReservation reservation =
        taskRegistry.beginPromotion(promoteCommand.getContainerID(),
            promoteCommand.getAssignmentEpoch());
    if (reservation == null) {
      LOG.info("DR promotion deferred for container {} epoch {} because " +
              "another target operation or different assignment is active",
          promoteCommand.getContainerID(), promoteCommand.getAssignmentEpoch());
      return;
    }
    queuedCount.incrementAndGet();
    try {
      executor.execute(() -> {
        queuedCount.decrementAndGet();
        invocationCount.incrementAndGet();
        long startTime = Time.monotonicNow();
        try {
          promote(promoteCommand, reservation, ozoneContainer, context);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          LOG.warn("Interrupted while promoting DR target container {} epoch {}",
              promoteCommand.getContainerID(),
              promoteCommand.getAssignmentEpoch());
        } catch (Exception e) {
          LOG.warn("Unable to promote DR target container {} epoch {}",
              promoteCommand.getContainerID(),
              promoteCommand.getAssignmentEpoch(), e);
        } finally {
          opsLatencyMs.add(Time.monotonicNow() - startTime);
          taskRegistry.endPromotion(reservation);
        }
      });
    } catch (RejectedExecutionException e) {
      queuedCount.decrementAndGet();
      taskRegistry.endPromotion(reservation);
      LOG.warn("DR promotion command for container {} epoch {} was rejected " +
              "by the executor (queue capacity {})",
          promoteCommand.getContainerID(), promoteCommand.getAssignmentEpoch(),
          maxQueueSize, e);
    }
  }

  private void promote(DRPromoteTargetContainerCommand command,
      ContainerDRTargetTaskRegistry.PromotionReservation reservation,
      OzoneContainer ozoneContainer, StateContext context) throws Exception {
    ContainerDRTargetTaskRegistry.ActiveTask activeTask =
        reservation.getActiveTask();
    if (activeTask != null && !activeTask.await(taskStopTimeout)) {
      LOG.warn("Timed out after {} waiting for DR target task for container " +
              "{} epoch {} to finish before promotion",
          taskStopTimeout, command.getContainerID(),
          command.getAssignmentEpoch());
      return;
    }
    if (!taskRegistry.isPromotionValid(reservation)) {
      LOG.info("Ignoring invalidated DR promotion for container {} epoch {}",
          command.getContainerID(), command.getAssignmentEpoch());
      return;
    }

    Container<?> container = ozoneContainer.getController()
        .getContainer(command.getContainerID());
    if (container == null) {
      LOG.warn("Ignoring DR promotion for missing container {} epoch {}",
          command.getContainerID(), command.getAssignmentEpoch());
      return;
    }
    if (!(container instanceof KeyValueContainer)) {
      LOG.warn("Ignoring DR promotion for non-KeyValue container {} epoch {}",
          command.getContainerID(), command.getAssignmentEpoch());
      return;
    }

    KeyValueContainer keyValueContainer = (KeyValueContainer)container;
    ContainerReplicaProto report;
    keyValueContainer.writeLockInterruptibly();
    try {
      if (!taskRegistry.isPromotionValid(reservation)) {
        LOG.info("Ignoring invalidated DR promotion for container {} epoch {}",
            command.getContainerID(), command.getAssignmentEpoch());
        return;
      }
      if (ozoneContainer.getController().getContainer(
          command.getContainerID()) != container) {
        return;
      }
      KeyValueContainerData data = keyValueContainer.getContainerData();
      if (!data.isDrReplica()) {
        if (data.getDrAssignmentEpoch() != command.getAssignmentEpoch() ||
            data.getState() !=
                ContainerProtos.ContainerDataProto.State.CLOSED ||
            data.getBlockCommitSequenceId() !=
                command.getFinalBlockCommitSequenceId()) {
          LOG.warn("Ignoring duplicate DR promotion for container {} epoch " +
                  "{} due to local epoch {}, state {}, and BCSID {}",
              command.getContainerID(), command.getAssignmentEpoch(),
              data.getDrAssignmentEpoch(),
              data.getState(),
              data.getBlockCommitSequenceId());
          return;
        }
      } else {
        keyValueContainer.promoteDrReplica(command.getAssignmentEpoch(),
            command.getFinalBlockCommitSequenceId());
        LOG.info("Promoted DR target container {} epoch {} at BCSID {}",
            command.getContainerID(), command.getAssignmentEpoch(),
            command.getFinalBlockCommitSequenceId());
      }
      report = keyValueContainer.getContainerReport();
    } finally {
      keyValueContainer.writeUnlock();
    }
    if (context != null) {
      context.sendIncrementalContainerReport(report);
    }
  }

  @Override
  public SCMCommandProto.Type getCommandType() {
    return SCMCommandProto.Type.drPromoteTargetContainerCommand;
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
