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

package org.apache.hadoop.hdds.scm.container.dr;

import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto2Codec;

/**
 * Restart-survivable DR progress evidence persisted by SCM.
 */
public final class SCMDRProgressCheckpoint {
  public static final int MAX_MESSAGE_LENGTH = 1024;
  private static final Codec<SCMDRProgressCheckpoint> CODEC =
      new DelegatedCodec<>(
          Proto2Codec.get(SCMDRProtocol.SCMDRProgressCheckpointProto
              .getDefaultInstance()),
          SCMDRProgressCheckpoint::fromProtobuf,
          SCMDRProgressCheckpoint::toProtobuf,
          SCMDRProgressCheckpoint.class, DelegatedCodec.CopyType.SHALLOW);

  private final long containerID;
  private final long assignmentEpoch;
  private final String targetDatanodeUuid;
  private final long durableBlockCommitSequenceId;
  private final long sourceBlockCommitSequenceId;
  private final long oldestUnrecoveredPutBlockTime;
  private final long lastReportReceivedTime;
  private final long checkpointTime;
  private final long lastDurableUpdateTime;
  private final Status status;
  private final FailureCode failureCode;
  private final String failureMessage;

  @SuppressWarnings("checkstyle:ParameterNumber")
  private SCMDRProgressCheckpoint(long containerID, long assignmentEpoch,
      String targetDatanodeUuid, long durableBlockCommitSequenceId,
      long sourceBlockCommitSequenceId, long oldestUnrecoveredPutBlockTime,
      long lastReportReceivedTime, long checkpointTime,
      long lastDurableUpdateTime, Status status, FailureCode failureCode,
      String failureMessage) {
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.targetDatanodeUuid = targetDatanodeUuid;
    this.durableBlockCommitSequenceId = durableBlockCommitSequenceId;
    this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
    this.oldestUnrecoveredPutBlockTime = oldestUnrecoveredPutBlockTime;
    this.lastReportReceivedTime = lastReportReceivedTime;
    this.checkpointTime = checkpointTime;
    this.lastDurableUpdateTime = lastDurableUpdateTime;
    this.status = status;
    this.failureCode = failureCode;
    this.failureMessage = failureMessage;
  }

  public static SCMDRProgressCheckpoint fromProgress(
      SCMDRProgressState progress, long lastReportReceivedTime, long checkpointTime) {
    return new SCMDRProgressCheckpoint(progress.getContainerID(),
        progress.getAssignmentEpoch(), progress.getTargetDatanodeUuid(),
        progress.getDurableBlockCommitSequenceId(),
        progress.getSourceBlockCommitSequenceId(),
        progress.getOldestUnrecoveredPutBlockTime(), lastReportReceivedTime,
        checkpointTime, progress.getLastDurableUpdateTime(),
        toCheckpointStatus(progress.getStatus()),
        toFailureCode(progress.getFailureCode()),
        cap(progress.getMessage()));
  }

  SCMDRProgressCheckpoint preserveDurableStatusFrom(
      SCMDRProgressCheckpoint existing) {
    if (status != Status.UNKNOWN || existing == null ||
        existing.status == Status.UNKNOWN) {
      return this;
    }
    return new SCMDRProgressCheckpoint(containerID, assignmentEpoch,
        targetDatanodeUuid, durableBlockCommitSequenceId,
        sourceBlockCommitSequenceId, oldestUnrecoveredPutBlockTime,
        lastReportReceivedTime, checkpointTime, lastDurableUpdateTime,
        existing.status, existing.failureCode, existing.failureMessage);
  }

  public SCMDRProtocol.SCMDRProgressCheckpointProto toProtobuf() {
    return SCMDRProtocol.SCMDRProgressCheckpointProto.newBuilder()
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setTargetDatanodeUuid(targetDatanodeUuid)
        .setDurableBlockCommitSequenceId(durableBlockCommitSequenceId)
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setOldestUnrecoveredPutBlockTime(oldestUnrecoveredPutBlockTime)
        .setLastReportReceivedTime(lastReportReceivedTime)
        .setCheckpointTime(checkpointTime)
        .setLastDurableUpdateTime(lastDurableUpdateTime)
        .setStatus(toProtoStatus(status))
        .setFailureCode(toProtoFailureCode(failureCode))
        .setFailureMessage(failureMessage)
        .build();
  }

  public static SCMDRProgressCheckpoint fromProtobuf(
      SCMDRProtocol.SCMDRProgressCheckpointProto proto) {
    return new SCMDRProgressCheckpoint(proto.getContainerID(),
        proto.getAssignmentEpoch(),
        proto.hasTargetDatanodeUuid() ? proto.getTargetDatanodeUuid() : "",
        proto.getDurableBlockCommitSequenceId(),
        proto.getSourceBlockCommitSequenceId(),
        proto.getOldestUnrecoveredPutBlockTime(),
        proto.getLastReportReceivedTime(), proto.getCheckpointTime(),
        proto.getLastDurableUpdateTime(), fromProtoStatus(proto.getStatus()),
        fromProtoFailureCode(proto.getFailureCode()),
        proto.hasFailureMessage() ? proto.getFailureMessage() : "");
  }

  public static Codec<SCMDRProgressCheckpoint> getCodec() {
    return CODEC;
  }

  private static Status toCheckpointStatus(
      DRContainerReplicationReportProto.Status status) {
    if (status == DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED) {
      return Status.CAUGHT_UP_CLOSED;
    }
    if (status == DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED) {
      return Status.FALLBACK_REQUIRED;
    }
    if (status ==
        DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED) {
      return Status.REASSIGNMENT_REQUIRED;
    }
    if (status == DRContainerReplicationReportProto.Status.STREAMING ||
        status == DRContainerReplicationReportProto.Status.CAUGHT_UP ||
        status == DRContainerReplicationReportProto.Status.NO_NEW_DELTAS) {
      return Status.REPLICATING;
    }
    return Status.UNKNOWN;
  }

  private static FailureCode toFailureCode(String failureCode) {
    if (failureCode == null || failureCode.isEmpty()) {
      return FailureCode.UNKNOWN;
    }
    try {
      return FailureCode.valueOf(failureCode);
    } catch (IllegalArgumentException ignored) {
      return FailureCode.OTHER;
    }
  }

  private static String cap(String message) {
    if (message == null) {
      return "";
    }
    if (message.length() <= MAX_MESSAGE_LENGTH) {
      return message;
    }
    return message.substring(0, MAX_MESSAGE_LENGTH);
  }

  private static SCMDRProtocol.SCMDRProgressCheckpointProto.Status
      toProtoStatus(Status status) {
    if (status == Status.UNKNOWN) {
      return SCMDRProtocol.SCMDRProgressCheckpointProto.Status
          .CHECKPOINT_STATUS_UNKNOWN;
    }
    return SCMDRProtocol.SCMDRProgressCheckpointProto.Status.valueOf(
        status.name());
  }

  private static Status fromProtoStatus(
      SCMDRProtocol.SCMDRProgressCheckpointProto.Status status) {
    if (status == SCMDRProtocol.SCMDRProgressCheckpointProto.Status
        .CHECKPOINT_STATUS_UNKNOWN) {
      return Status.UNKNOWN;
    }
    return Status.valueOf(status.name());
  }

  private static SCMDRProtocol.SCMDRProgressCheckpointProto.FailureCode
      toProtoFailureCode(FailureCode failureCode) {
    if (failureCode == FailureCode.UNKNOWN) {
      return SCMDRProtocol.SCMDRProgressCheckpointProto.FailureCode
          .FAILURE_UNKNOWN;
    }
    return SCMDRProtocol.SCMDRProgressCheckpointProto.FailureCode.valueOf(
        failureCode.name());
  }

  private static FailureCode fromProtoFailureCode(
      SCMDRProtocol.SCMDRProgressCheckpointProto.FailureCode failureCode) {
    if (failureCode == SCMDRProtocol.SCMDRProgressCheckpointProto
        .FailureCode.FAILURE_UNKNOWN) {
      return FailureCode.UNKNOWN;
    }
    return FailureCode.valueOf(failureCode.name());
  }

  public long getContainerID() {
    return containerID;
  }

  public long getAssignmentEpoch() {
    return assignmentEpoch;
  }

  public String getTargetDatanodeUuid() {
    return targetDatanodeUuid;
  }

  public long getDurableBlockCommitSequenceId() {
    return durableBlockCommitSequenceId;
  }

  public long getSourceBlockCommitSequenceId() {
    return sourceBlockCommitSequenceId;
  }

  public long getOldestUnrecoveredPutBlockTime() {
    return oldestUnrecoveredPutBlockTime;
  }

  public long getLastReportReceivedTime() {
    return lastReportReceivedTime;
  }

  public long getCheckpointTime() {
    return checkpointTime;
  }

  public long getLastDurableUpdateTime() {
    return lastDurableUpdateTime;
  }

  public Status getStatus() {
    return status;
  }

  public FailureCode getFailureCode() {
    return failureCode;
  }

  public String getFailureMessage() {
    return failureMessage;
  }

  /**
   * Returns whether this checkpoint can be used as DR read evidence.
   *
   * <p>A checkpoint reporting {@link Status#REASSIGNMENT_REQUIRED} is excluded
   * only when its failure code is {@link FailureCode#TARGET_CONTAINER_EXISTS}.
   * In that case, the target rejected the DR assignment because the container
   * already exists and may not be the assigned DR replica. A checkpoint for a
   * reassignment blocked by SCM remains usable because it does not establish
   * that the current target's replica is unreadable.
   *
   * <p>A {@link Status#FALLBACK_REQUIRED} checkpoint is usable only when its
   * durable BCSID proves the target has a committed block prefix to serve.
   */
  public boolean isUsableForRead() {
    return (status != Status.REASSIGNMENT_REQUIRED ||
        failureCode != FailureCode.TARGET_CONTAINER_EXISTS) &&
        (status != Status.FALLBACK_REQUIRED ||
            durableBlockCommitSequenceId > 0L);
  }

  @Override
  public String toString() {
    return "SCMDRProgressCheckpoint{" +
        "containerID=" + containerID +
        ", assignmentEpoch=" + assignmentEpoch +
        ", targetDatanodeUuid='" + targetDatanodeUuid + '\'' +
        ", durableBlockCommitSequenceId=" + durableBlockCommitSequenceId +
        ", sourceBlockCommitSequenceId=" + sourceBlockCommitSequenceId +
        ", oldestUnrecoveredPutBlockTime=" + oldestUnrecoveredPutBlockTime +
        ", lastReportReceivedTime=" + lastReportReceivedTime +
        ", checkpointTime=" + checkpointTime +
        ", lastDurableUpdateTime=" + lastDurableUpdateTime +
        ", status=" + status +
        ", failureCode=" + failureCode +
        ", failureMessage='" + failureMessage + '\'' +
        '}';
  }

  /**
   * Restart-survivable durable DR progress status.
   */
  public enum Status {
    UNKNOWN,
    REPLICATING,
    CAUGHT_UP_CLOSED,
    FALLBACK_REQUIRED,
    REASSIGNMENT_REQUIRED
  }

  /**
   * Coarse restart-survivable DR failure code.
   */
  public enum FailureCode {
    UNKNOWN,
    DELTA_GAP,
    BLOCK_UNAVAILABLE,
    TARGET_CONTAINER_EXISTS,
    REASSIGNED_UNRESPONSIVE,
    REASSIGNED_RPO_BREACH,
    REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET,
    REASSIGNMENT_BLOCKED_MAX_ATTEMPTS,
    OTHER
  }
}
