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

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableRate;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.statemachine.SCMConnectionManager;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.statemachine.commandhandler.CommandHandler;
import org.apache.hadoop.ozone.container.common.utils.ContainerLogger;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupSourceDeltasCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Deletes source-side DR delta records after SCM accepts the host replica.
 */
public class DRCleanupSourceDeltasCommandHandler implements CommandHandler {

  private static final Logger LOG =
      LoggerFactory.getLogger(DRCleanupSourceDeltasCommandHandler.class);

  private final ExecutorService executor;
  private final int maxQueueSize;
  private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
  private final AtomicInteger queuedCount = new AtomicInteger();
  private final AtomicInteger invocationCount = new AtomicInteger();
  private final MutableRate opsLatencyMs;

  public DRCleanupSourceDeltasCommandHandler(ExecutorService executor,
      int maxQueueSize) {
    this.executor = executor;
    this.maxQueueSize = maxQueueSize;
    MetricsRegistry registry = new MetricsRegistry(
        DRCleanupSourceDeltasCommandHandler.class.getSimpleName());
    this.opsLatencyMs = registry.newRate(SCMCommandProto.Type.drCleanupSourceDeltasCommand + "Ms");
  }

  @Override
  public void handle(SCMCommand<?> command, OzoneContainer container,
      StateContext context, SCMConnectionManager connectionManager) {
    DRCleanupSourceDeltasCommand cleanupCommand =
        (DRCleanupSourceDeltasCommand)command;
    String key = cleanupCommand.getContainerID() + "#" +
        cleanupCommand.getAssignmentEpoch();
    if (!inFlight.add(key)) {
      return;
    }
    queuedCount.incrementAndGet();
    try {
      executor.execute(() -> {
        queuedCount.decrementAndGet();
        invocationCount.incrementAndGet();
        long startTime = Time.monotonicNow();
        try {
          cleanup(cleanupCommand, container);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          LOG.warn("Interrupted while cleaning up DR source deltas for " +
                  "container {} epoch {}",
              cleanupCommand.getContainerID(),
              cleanupCommand.getAssignmentEpoch());
        } catch (Exception ex) {
          LOG.warn("Failed to cleanup DR source deltas for container {} " +
                  "epoch {}",
              cleanupCommand.getContainerID(),
              cleanupCommand.getAssignmentEpoch(), ex);
        } finally {
          opsLatencyMs.add(Time.monotonicNow() - startTime);
          inFlight.remove(key);
        }
      });
    } catch (RejectedExecutionException ex) {
      queuedCount.decrementAndGet();
      inFlight.remove(key);
      LOG.warn("DR source delta cleanup command for container {} epoch {} " +
              "was rejected by the executor (queue capacity {})",
          cleanupCommand.getContainerID(), cleanupCommand.getAssignmentEpoch(),
          maxQueueSize, ex);
    }
  }

  private void cleanup(DRCleanupSourceDeltasCommand command,
      OzoneContainer ozoneContainer) throws IOException, InterruptedException {
    Container<?> container =
        ozoneContainer.getContainerSet().getContainer(command.getContainerID());
    if (container == null) {
      LOG.info("DR source delta cleanup skipped for missing container {}",
          command.getContainerID());
      return;
    }
    if (!(container instanceof KeyValueContainer)) {
      LOG.warn("DR source delta cleanup skipped for non-keyvalue container {}",
          command.getContainerID());
      return;
    }

    KeyValueContainer keyValueContainer = (KeyValueContainer)container;
    keyValueContainer.writeLockInterruptibly();
    try {
      if (ozoneContainer.getContainerSet().getContainer(
          command.getContainerID()) != container) {
        LOG.info("DR source delta cleanup skipped for replaced container {}",
            command.getContainerID());
        return;
      }
      KeyValueContainerData containerData =
          keyValueContainer.getContainerData();
      if (containerData.getState() !=
          ContainerProtos.ContainerDataProto.State.CLOSED) {
        LOG.warn("Ignore DR source delta cleanup for container {} in state {}",
            command.getContainerID(), containerData.getState());
        return;
      }

      final long scmFinalBcsid = command.getSourceFinalBlockCommitSequenceId();
      final long containerBcsid = containerData.getBlockCommitSequenceId();
      if (containerBcsid != scmFinalBcsid) {
        LOG.warn("Ignore DR source delta cleanup for container {}: "
            + "container BCSID {} differs from source-final BCSID {}",
            command.getContainerID(), containerBcsid, scmFinalBcsid);
        return;
      }

      try (DBHandle db = BlockUtils.getDB(containerData,
          containerData.getVolume().getConf())) {
        if (!DRBlockDeltaCleaner.deleteAll(db, containerData)) {
          return;
        }
      }
      ContainerLogger.logDrSourceDeltasCleaned(containerData,
          command.getAssignmentEpoch(),
          command.getSourceFinalBlockCommitSequenceId());
      LOG.info("Deleted DR source delta records for container {} up to "
          + "source final BCSID {}", command.getContainerID(),
          command.getSourceFinalBlockCommitSequenceId());
    } finally {
      keyValueContainer.writeUnlock();
    }
  }

  @Override
  public SCMCommandProto.Type getCommandType() {
    return SCMCommandProto.Type.drCleanupSourceDeltasCommand;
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
