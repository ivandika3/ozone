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
import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableRate;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.statemachine.SCMConnectionManager;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.statemachine.commandhandler.CommandHandler;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.apache.hadoop.ozone.protocol.commands.DRValidateTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.util.Time;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Compares a caught-up DR target replica with one pinned closed source replica.
 */
public final class DRValidateTargetContainerCommandHandler
    implements CommandHandler {
  private static final Logger LOG = LoggerFactory.getLogger(
      DRValidateTargetContainerCommandHandler.class);

  /**
   * Retrieves the checksum from the pinned source replica at the highest
   * BCSID found in the target's live blocks.
   */
  @FunctionalInterface
  public interface SourceChecksumProvider {
    DRContainerChecksumInfo get(DRValidateTargetContainerCommand command,
        long validationBlockCommitSequenceId) throws Exception;
  }

  /**
   * Creates the provider used to request the checksum from the closed source
   * replica selected for a validation command. The validation BCSID is read
   * from the target when the command runs, not from SCM progress.
   */
  public static SourceChecksumProvider createSourceChecksumProvider(
      SecurityConfig securityConfig, CertificateClient certClient,
      Duration validationTimeout) {
    return new GrpcSourceChecksumProvider(securityConfig, certClient,
        validationTimeout);
  }

  private static final class GrpcSourceChecksumProvider
      implements SourceChecksumProvider {
    private final SecurityConfig securityConfig;
    private final CertificateClient certClient;
    private final Duration validationTimeout;

    private GrpcSourceChecksumProvider(SecurityConfig securityConfig,
        CertificateClient certClient, Duration validationTimeout) {
      this.securityConfig = securityConfig;
      this.certClient = certClient;
      this.validationTimeout = validationTimeout;
    }

    @Override
    public DRContainerChecksumInfo get(DRValidateTargetContainerCommand command,
        long validationBlockCommitSequenceId) throws Exception {
      DatanodeDetails source = command.getSource();
      try (GrpcReplicationClient client =
          GrpcReplicationClient.createForDRReplication(
              source.getIpAddress(),
              source.getPort(DatanodeDetails.Port.Name.REPLICATION).getValue(),
              securityConfig, certClient)) {
        ContainerProtos.DRContainerChecksumResponseProto response;
        try {
          response = client.getDRContainerChecksum(
                ContainerProtos.DRContainerChecksumRequestProto.newBuilder()
                    .setContainerID(command.getContainerID())
                    .setExpectedFinalBlockCommitSequenceId(
                        command.getFinalBlockCommitSequenceId())
                    .setValidationBlockCommitSequenceId(
                        validationBlockCommitSequenceId)
                    .setCurrentChecksumVersion(
                        DRContainerChecksumVersion.CURRENT_VERSION)
                    .build(),
                validationTimeout.toMillis(), TimeUnit.MILLISECONDS).get();
        } catch (ExecutionException e) {
          Throwable cause = e.getCause();
          if (cause instanceof StatusRuntimeException &&
              ((StatusRuntimeException) cause).getStatus().getCode() ==
                  Status.Code.FAILED_PRECONDITION) {
            throw new DRContainerChecksumMismatchException(
                cause.getMessage());
          }
          throw e;
        }
        return new DRContainerChecksumInfo(response.getContainerID(),
            response.getValidationBlockCommitSequenceId(),
            response.getFinalBlockCommitSequenceId(),
            response.getChecksumVersion(),
            response.getContainerDataChecksum().toByteArray());
      }
    }
  }

  /**
   * Calculates the checksum of the local target replica.
   */
  @FunctionalInterface
  public interface TargetChecksumProvider {
    DRContainerChecksumInfo get(KeyValueContainer container,
        long finalBlockCommitSequenceId, int checksumVersion) throws Exception;
  }

  /**
   * Creates the provider used to calculate the checksum of the local caught-up
   * DR target replica.
   */
  public static TargetChecksumProvider createTargetChecksumProvider(
      DRContainerChecksumCalculator checksumCalculator) {
    return new LocalTargetChecksumProvider(checksumCalculator);
  }

  private static final class LocalTargetChecksumProvider
      implements TargetChecksumProvider {
    private final DRContainerChecksumCalculator checksumCalculator;

    private LocalTargetChecksumProvider(
        DRContainerChecksumCalculator checksumCalculator) {
      this.checksumCalculator = checksumCalculator;
    }

    @Override
    public DRContainerChecksumInfo get(KeyValueContainer container,
        long finalBlockCommitSequenceId, int checksumVersion) throws Exception {
      return checksumCalculator.calculateTarget(container,
          finalBlockCommitSequenceId, checksumVersion);
    }
  }

  private final ContainerDRTargetTaskRegistry taskRegistry;
  private final Duration taskStopTimeout;
  private final SourceChecksumProvider sourceChecksumProvider;
  private final TargetChecksumProvider targetChecksumProvider;
  private final ExecutorService executor;
  private final int maxQueueSize;
  private final AtomicInteger queuedCount = new AtomicInteger();
  private final AtomicInteger invocationCount = new AtomicInteger();
  private final MutableRate opsLatencyMs;

  public DRValidateTargetContainerCommandHandler(
      ContainerDRTargetTaskRegistry taskRegistry, Duration taskStopTimeout,
      SourceChecksumProvider sourceChecksumProvider,
      TargetChecksumProvider targetChecksumProvider, ExecutorService executor,
      int maxQueueSize) {
    this.taskRegistry = taskRegistry;
    this.taskStopTimeout = taskStopTimeout;
    this.sourceChecksumProvider = sourceChecksumProvider;
    this.targetChecksumProvider = targetChecksumProvider;
    this.executor = executor;
    this.maxQueueSize = maxQueueSize;
    MetricsRegistry registry = new MetricsRegistry(
        DRValidateTargetContainerCommandHandler.class.getSimpleName());
    this.opsLatencyMs = registry.newRate(SCMCommandProto.Type.drValidateTargetContainerCommand + "Ms");
  }

  @Override
  public void handle(SCMCommand<?> command, OzoneContainer ozoneContainer,
      StateContext context, SCMConnectionManager connectionManager) {
    DRValidateTargetContainerCommand validationCommand =
        (DRValidateTargetContainerCommand)command;
    ContainerDRTargetTaskRegistry.ValidationReservation reservation =
        taskRegistry.beginValidation(validationCommand.getContainerID(),
            validationCommand.getAssignmentEpoch());
    if (reservation == null) {
      LOG.debug("DR validation deferred for container {} epoch {} because " +
              "another target operation or different assignment is active",
          validationCommand.getContainerID(),
          validationCommand.getAssignmentEpoch());
      return;
    }
    queuedCount.incrementAndGet();
    try {
      executor.execute(() -> {
        queuedCount.decrementAndGet();
        invocationCount.incrementAndGet();
        long startTime = Time.monotonicNow();
        try {
          validate(validationCommand, reservation, ozoneContainer, context);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          LOG.warn("Interrupted while validating DR target container {} epoch {}",
              validationCommand.getContainerID(),
              validationCommand.getAssignmentEpoch());
        } catch (Exception e) {
          LOG.warn("Unable to validate DR target container {} epoch {}",
              validationCommand.getContainerID(),
              validationCommand.getAssignmentEpoch(), e);
        } finally {
          opsLatencyMs.add(Time.monotonicNow() - startTime);
          taskRegistry.endValidation(reservation);
        }
      });
    } catch (RejectedExecutionException e) {
      queuedCount.decrementAndGet();
      taskRegistry.endValidation(reservation);
      LOG.warn("DR validation command for container {} epoch {} was rejected " +
              "by the executor (queue capacity {})",
          validationCommand.getContainerID(),
          validationCommand.getAssignmentEpoch(), maxQueueSize, e);
    }
  }

  private void validate(DRValidateTargetContainerCommand command,
      ContainerDRTargetTaskRegistry.ValidationReservation reservation,
      OzoneContainer ozoneContainer, StateContext context) throws Exception {
    ContainerDRTargetTaskRegistry.ActiveTask activeTask =
        reservation.getActiveTask();
    if (activeTask != null && !activeTask.await(taskStopTimeout)) {
      LOG.warn("Timed out after {} waiting for DR target task for container " +
              "{} epoch {} to finish before validation",
          taskStopTimeout, command.getContainerID(),
          command.getAssignmentEpoch());
      return;
    }

    Container<?> container = ozoneContainer.getController()
        .getContainer(command.getContainerID());
    if (!(container instanceof KeyValueContainer)) {
      return;
    }
    KeyValueContainer keyValueContainer = (KeyValueContainer)container;
    keyValueContainer.readLockInterruptibly();
    try {
      KeyValueContainerData data = keyValueContainer.getContainerData();
      if (!matchesAssignment(data, command)) {
        logValidationIgnored(command);
        return;
      }
      if (!hasExpectedFinalBcsid(data, command)) {
        reportFinalBcsidMismatch(command, data, context);
        return;
      }
    } finally {
      keyValueContainer.readUnlock();
    }

    try {
      DRContainerChecksumInfo target;
      keyValueContainer.readLockInterruptibly();
      try {
        KeyValueContainerData data = keyValueContainer.getContainerData();
        if (!matchesAssignment(data, command)) {
          logValidationIgnored(command);
          return;
        }
        if (!hasExpectedFinalBcsid(data, command)) {
          reportFinalBcsidMismatch(command, data, context);
          return;
        }
        target = targetChecksumProvider.get(keyValueContainer,
            command.getFinalBlockCommitSequenceId(),
            DRContainerChecksumVersion.CURRENT_VERSION);
      } finally {
        keyValueContainer.readUnlock();
      }
      long validationBlockCommitSequenceId =
          target.getValidationBlockCommitSequenceId();
      DRContainerChecksumInfo source = sourceChecksumProvider.get(command,
          validationBlockCommitSequenceId);
      if (source.getContainerID() != command.getContainerID() ||
          source.getValidationBlockCommitSequenceId() !=
              validationBlockCommitSequenceId ||
          source.getFinalBlockCommitSequenceId() !=
              command.getFinalBlockCommitSequenceId() ||
          target.getContainerID() != command.getContainerID() ||
          target.getFinalBlockCommitSequenceId() !=
              command.getFinalBlockCommitSequenceId() ||
          source.getVersion() != target.getVersion()) {
        throw new DRContainerChecksumMismatchException(
            "DR checksum metadata does not match validation command: " +
            "command(container=" + command.getContainerID() +
            ", validation BCSID=" + validationBlockCommitSequenceId +
            ", final BCSID=" + command.getFinalBlockCommitSequenceId() +
            "), source(container=" + source.getContainerID() +
            ", validation BCSID=" +
            source.getValidationBlockCommitSequenceId() +
            ", final BCSID=" + source.getFinalBlockCommitSequenceId() +
            ", version=" + source.getVersion() +
            "), target(container=" + target.getContainerID() +
            ", validation BCSID=" +
            target.getValidationBlockCommitSequenceId() +
            ", final BCSID=" + target.getFinalBlockCommitSequenceId() +
            ", version=" + target.getVersion() + ")");
      }

      boolean matches = Arrays.equals(source.getContainerDataChecksum(),
          target.getContainerDataChecksum());
      if (!matches) {
        LOG.warn("DR checksum mismatch for container {} epoch {} at validation " +
              "BCSID {} and final BCSID {} between source {} and target {} " +
              "using checksum version {}",
            command.getContainerID(), command.getAssignmentEpoch(),
            validationBlockCommitSequenceId,
            command.getFinalBlockCommitSequenceId(),
            command.getSource().getUuidString(),
            command.getTarget().getUuidString(), source.getVersion());
      }
      report(command, matches, context);
    } catch (DRContainerChecksumMismatchException e) {
      LOG.warn("DR checksum validation rejected for container {} epoch {}: {}",
          command.getContainerID(), command.getAssignmentEpoch(),
          e.getMessage());
      report(command, false, context);
    }
  }

  private static boolean matchesAssignment(KeyValueContainerData data,
      DRValidateTargetContainerCommand command) {
    return data.isDrReplica() &&
        data.getDrAssignmentEpoch() == command.getAssignmentEpoch();
  }

  private static boolean hasExpectedFinalBcsid(KeyValueContainerData data,
      DRValidateTargetContainerCommand command) {
    return data.getBlockCommitSequenceId() ==
        command.getFinalBlockCommitSequenceId();
  }

  private static void reportFinalBcsidMismatch(
      DRValidateTargetContainerCommand command, KeyValueContainerData data,
      StateContext context) {
    LOG.warn("DR validation final BCSID mismatch for container {} epoch {}: " +
            "expected {}, found {}",
        command.getContainerID(), command.getAssignmentEpoch(),
        command.getFinalBlockCommitSequenceId(),
        data.getBlockCommitSequenceId());
    report(command, false, context);
  }

  private static void logValidationIgnored(
      DRValidateTargetContainerCommand command) {
    LOG.warn("Ignoring DR validation for container {} epoch {} due to " +
            "local DR identity mismatch",
        command.getContainerID(), command.getAssignmentEpoch());
  }

  private static void report(DRValidateTargetContainerCommand command,
      boolean matches, StateContext context) {
    if (context == null) {
      return;
    }
    DRContainerReplicationReportProto.Status status = matches ?
        DRContainerReplicationReportProto.Status.CHECKSUM_VALIDATED :
        DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH;
    context.addIncrementalDRContainerReplicationReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(command.getContainerID())
            .setSource(command.getSource().getProtoBufMessage())
            .setTarget(command.getTarget().getProtoBufMessage())
            .setAssignmentEpoch(command.getAssignmentEpoch())
            .setDurableBlockCommitSequenceId(
                command.getFinalBlockCommitSequenceId())
            .setSourceBlockCommitSequenceId(
                command.getFinalBlockCommitSequenceId())
            .setActiveSourceUuid(command.getSource().getUuidString())
            .setReportTime(Time.now())
            .setStatus(status)
            .build());
  }

  @Override
  public SCMCommandProto.Type getCommandType() {
    return SCMCommandProto.Type.drValidateTargetContainerCommand;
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
