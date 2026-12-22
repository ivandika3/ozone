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

import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.ratis.util.Preconditions;

/**
 * SCM's high-frequency view of a container DR stream.
 */
public final class SCMDRProgressState {
  private final long containerID;
  private final long assignmentEpoch;
  private final String targetDatanodeUuid;
  private final long durableBlockCommitSequenceId;
  private final long sourceBlockCommitSequenceId;
  private final long latestSourcePutBlockTime;
  private final long oldestUnrecoveredPutBlockTime;
  private final long lastDurableUpdateTime;
  private final String activeSourceUuid;
  private final String lastFailedSourceUuid;
  private final String failureCode;
  private final long bytesApplied;
  private final long batchesApplied;
  private final long reportTime;
  private final DRContainerReplicationReportProto.Status status;
  private final String message;
  private final long lastCheckpointTime;

  @SuppressWarnings("checkstyle:ParameterNumber")
  private SCMDRProgressState(long containerID, long assignmentEpoch, String targetDatanodeUuid,
      long durableBlockCommitSequenceId, long sourceBlockCommitSequenceId,
      long latestSourcePutBlockTime, long oldestUnrecoveredPutBlockTime,
      long lastDurableUpdateTime, String activeSourceUuid,
      String lastFailedSourceUuid, String failureCode, long bytesApplied,
      long batchesApplied, long reportTime,
      DRContainerReplicationReportProto.Status status, String message,
      long lastCheckpointTime) {
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.targetDatanodeUuid = targetDatanodeUuid;
    this.durableBlockCommitSequenceId = durableBlockCommitSequenceId;
    this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
    this.latestSourcePutBlockTime = latestSourcePutBlockTime;
    this.oldestUnrecoveredPutBlockTime = oldestUnrecoveredPutBlockTime;
    this.lastDurableUpdateTime = lastDurableUpdateTime;
    this.activeSourceUuid = activeSourceUuid;
    this.lastFailedSourceUuid = lastFailedSourceUuid;
    this.failureCode = failureCode;
    this.bytesApplied = bytesApplied;
    this.batchesApplied = batchesApplied;
    this.reportTime = reportTime;
    this.status = status;
    this.message = message;
    this.lastCheckpointTime = lastCheckpointTime;
  }

  public static SCMDRProgressState fromReport(
      DRContainerReplicationReportProto report, long lastCheckpointTime) {
    return new Builder()
        .setContainerID(report.getContainerID())
        .setAssignmentEpoch(report.getAssignmentEpoch())
        .setTargetDatanodeUuid(DatanodeDetails.getFromProtoBuf(report.getTarget()).getUuidString())
        .setDurableBlockCommitSequenceId(
            report.getDurableBlockCommitSequenceId())
        .setSourceBlockCommitSequenceId(report.getSourceBlockCommitSequenceId())
        .setLatestSourcePutBlockTime(report.hasLatestSourcePutBlockTime() ?
            report.getLatestSourcePutBlockTime() : 0L)
        .setOldestUnrecoveredPutBlockTime(
            report.hasOldestUnrecoveredPutBlockTime() ?
                report.getOldestUnrecoveredPutBlockTime() : 0L)
        .setLastDurableUpdateTime(report.hasLastDurableUpdateTime() ?
            report.getLastDurableUpdateTime() : 0L)
        .setActiveSourceUuid(
            report.hasActiveSourceUuid() ? report.getActiveSourceUuid() : "")
        .setLastFailedSourceUuid(report.hasLastFailedSourceUuid() ?
            report.getLastFailedSourceUuid() : "")
        .setFailureCode(report.hasFailureCode() ? report.getFailureCode() : "")
        .setBytesApplied(report.hasBytesApplied() ? report.getBytesApplied() :
            0L)
        .setBatchesApplied(
            report.hasBatchesApplied() ? report.getBatchesApplied() : 0L)
        .setReportTime(report.getReportTime())
        .setStatus(report.getStatus())
        .setMessage(report.hasMessage() ? report.getMessage() : "")
        .setLastCheckpointTime(lastCheckpointTime)
        .build();
  }

  public SCMDRProgressState withLastCheckpointTime(long checkpointTime) {
    return toBuilder()
        .setLastCheckpointTime(checkpointTime)
        .build();
  }

  public SCMDRProgressState withLastDurableUpdateTime(
      long durableUpdateTime) {
    return toBuilder()
        .setLastDurableUpdateTime(durableUpdateTime)
        .build();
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

  public long getLatestSourcePutBlockTime() {
    return latestSourcePutBlockTime;
  }

  public long getOldestUnrecoveredPutBlockTime() {
    return oldestUnrecoveredPutBlockTime;
  }

  public long getLastDurableUpdateTime() {
    return lastDurableUpdateTime;
  }

  public String getActiveSourceUuid() {
    return activeSourceUuid;
  }

  public String getLastFailedSourceUuid() {
    return lastFailedSourceUuid;
  }

  public String getFailureCode() {
    return failureCode;
  }

  public long getBytesApplied() {
    return bytesApplied;
  }

  public long getBatchesApplied() {
    return batchesApplied;
  }

  public long getReportTime() {
    return reportTime;
  }

  public DRContainerReplicationReportProto.Status getStatus() {
    return status;
  }

  public String getMessage() {
    return message;
  }

  public long getLastCheckpointTime() {
    return lastCheckpointTime;
  }

  /**
   * Returns whether this progress state can be used as DR read evidence.
   *
   * <p>A {@code REASSIGNMENT_REQUIRED} progress report is excluded only when
   * its failure code is {@code TARGET_CONTAINER_EXISTS}. In that case, the
   * target rejected the DR assignment because the container already exists and
   * may not be the assigned DR replica. A report for a reassignment blocked by
   * SCM remains usable because it does not establish that the current target's
   * replica is unreadable.
   *
   * <p>A {@code FALLBACK_REQUIRED} report is usable only when its durable BCSID
   * proves the target has a committed block prefix to serve.
   */
  public boolean isUsableForRead() {
    return (status != DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED ||
        !SCMDRProgressCheckpoint.FailureCode.TARGET_CONTAINER_EXISTS.name()
            .equals(failureCode)) &&
        (status != DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED ||
            durableBlockCommitSequenceId > 0L);
  }

  public Builder toBuilder() {
    return new Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setTargetDatanodeUuid(targetDatanodeUuid)
        .setDurableBlockCommitSequenceId(durableBlockCommitSequenceId)
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setLatestSourcePutBlockTime(latestSourcePutBlockTime)
        .setOldestUnrecoveredPutBlockTime(oldestUnrecoveredPutBlockTime)
        .setLastDurableUpdateTime(lastDurableUpdateTime)
        .setActiveSourceUuid(activeSourceUuid)
        .setLastFailedSourceUuid(lastFailedSourceUuid)
        .setFailureCode(failureCode)
        .setBytesApplied(bytesApplied)
        .setBatchesApplied(batchesApplied)
        .setReportTime(reportTime)
        .setStatus(status)
        .setMessage(message)
        .setLastCheckpointTime(lastCheckpointTime);
  }

  @Override
  public String toString() {
    return "SCMDRProgressState{" +
        "containerID=" + containerID +
        ", assignmentEpoch=" + assignmentEpoch +
        ", targetDatanodeUuid=" + targetDatanodeUuid +
        ", durableBlockCommitSequenceId=" + durableBlockCommitSequenceId +
        ", sourceBlockCommitSequenceId=" + sourceBlockCommitSequenceId +
        ", latestSourcePutBlockTime=" + latestSourcePutBlockTime +
        ", oldestUnrecoveredPutBlockTime=" + oldestUnrecoveredPutBlockTime +
        ", lastDurableUpdateTime=" + lastDurableUpdateTime +
        ", activeSourceUuid='" + activeSourceUuid + '\'' +
        ", lastFailedSourceUuid='" + lastFailedSourceUuid + '\'' +
        ", failureCode='" + failureCode + '\'' +
        ", bytesApplied=" + bytesApplied +
        ", batchesApplied=" + batchesApplied +
        ", reportTime=" + reportTime +
        ", status=" + status +
        ", message='" + message + '\'' +
        ", lastCheckpointTime=" + lastCheckpointTime +
        '}';
  }

  /**
   * Builder class for SCMDRProgressState.
   */
  public static class Builder {
    private long containerID;
    private long assignmentEpoch;
    private String targetDatanodeUuid;
    private long durableBlockCommitSequenceId;
    private long sourceBlockCommitSequenceId;
    private long latestSourcePutBlockTime;
    private long oldestUnrecoveredPutBlockTime;
    private long lastDurableUpdateTime;
    private String activeSourceUuid;
    private String lastFailedSourceUuid;
    private String failureCode;
    private long bytesApplied;
    private long batchesApplied;
    private long reportTime;
    private DRContainerReplicationReportProto.Status status;
    private String message;
    private long lastCheckpointTime;

    public Builder setContainerID(long containerID) {
      this.containerID = containerID;
      return this;
    }

    public Builder setAssignmentEpoch(long assignmentEpoch) {
      this.assignmentEpoch = assignmentEpoch;
      return this;
    }

    public Builder setTargetDatanodeUuid(String targetDatanodeUuid) {
      this.targetDatanodeUuid = targetDatanodeUuid;
      return this;
    }

    public Builder setDurableBlockCommitSequenceId(
        long durableBlockCommitSequenceId) {
      this.durableBlockCommitSequenceId = durableBlockCommitSequenceId;
      return this;
    }

    public Builder setSourceBlockCommitSequenceId(
        long sourceBlockCommitSequenceId) {
      this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
      return this;
    }

    public Builder setLatestSourcePutBlockTime(
        long latestSourcePutBlockTime) {
      this.latestSourcePutBlockTime = latestSourcePutBlockTime;
      return this;
    }

    public Builder setOldestUnrecoveredPutBlockTime(
        long oldestUnrecoveredPutBlockTime) {
      this.oldestUnrecoveredPutBlockTime = oldestUnrecoveredPutBlockTime;
      return this;
    }

    public Builder setLastDurableUpdateTime(long lastDurableUpdateTime) {
      this.lastDurableUpdateTime = lastDurableUpdateTime;
      return this;
    }

    public Builder setActiveSourceUuid(String activeSourceUuid) {
      this.activeSourceUuid = activeSourceUuid;
      return this;
    }

    public Builder setLastFailedSourceUuid(String lastFailedSourceUuid) {
      this.lastFailedSourceUuid = lastFailedSourceUuid;
      return this;
    }

    public Builder setFailureCode(String failureCode) {
      this.failureCode = failureCode;
      return this;
    }

    public Builder setBytesApplied(long bytesApplied) {
      this.bytesApplied = bytesApplied;
      return this;
    }

    public Builder setBatchesApplied(long batchesApplied) {
      this.batchesApplied = batchesApplied;
      return this;
    }

    public Builder setReportTime(long reportTime) {
      this.reportTime = reportTime;
      return this;
    }

    public Builder setStatus(DRContainerReplicationReportProto.Status status) {
      this.status = status;
      return this;
    }

    public Builder setMessage(String message) {
      this.message = message;
      return this;
    }

    public Builder setLastCheckpointTime(long lastCheckpointTime) {
      this.lastCheckpointTime = lastCheckpointTime;
      return this;
    }

    public SCMDRProgressState build() {
      Preconditions.assertNotNull(targetDatanodeUuid, "targetDatanodeUuid");
      return new SCMDRProgressState(containerID, assignmentEpoch, targetDatanodeUuid,
          durableBlockCommitSequenceId, sourceBlockCommitSequenceId,
          latestSourcePutBlockTime, oldestUnrecoveredPutBlockTime,
          lastDurableUpdateTime, activeSourceUuid, lastFailedSourceUuid,
          failureCode, bytesApplied, batchesApplied, reportTime, status,
          message, lastCheckpointTime);
    }
  }
}
