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

package org.apache.hadoop.ozone.om.helpers;

import com.google.common.base.Preconditions;
import jakarta.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto2Codec;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.IncrementalReplicationTask;

/**
 * Incremental replication command.
 */
public final class OmIncrementalReplicationTask {
  private static final Codec<OmIncrementalReplicationTask> CODEC = new DelegatedCodec<>(
      Proto2Codec.get(IncrementalReplicationTask.getDefaultInstance()),
      OmIncrementalReplicationTask::getFromProtobuf,
      OmIncrementalReplicationTask::getProtobuf,
      OmIncrementalReplicationTask.class
  );

  private final long taskId;
  private final long commandId;
  private final UUID jobworkerId;

  private final String diffToken;
  private final int numOfEntries;

  // TODO: This error message can be populated with CommandResultCode instead
  private final String errorMessage;
  private final int retryTimes;

  private final long modificationTime;

  @Nullable
  private List<DiffReportEntryProto> retryDiffs;

  @SuppressWarnings("checkstyle:ParameterNumber")
  public OmIncrementalReplicationTask(long taskId, long commandId, UUID jobworkerId, String diffToken,
      int numOfEntries, String errorMessage, int retryTimes, long modificationTime,
      @Nullable List<DiffReportEntryProto> retryDiffs) {
    this.taskId = taskId;
    this.commandId = commandId;
    this.jobworkerId = jobworkerId;
    this.diffToken = diffToken;
    this.numOfEntries = numOfEntries;
    this.errorMessage = errorMessage;
    this.retryTimes = retryTimes;
    this.modificationTime = modificationTime;
    this.retryDiffs = retryDiffs;
  }

  public static Codec<OmIncrementalReplicationTask> getCodec() {
    return CODEC;
  }

  public long getTaskId() {
    return taskId;
  }

  public long getCommandId() {
    return commandId;
  }

  public UUID getJobworkerId() {
    return jobworkerId;
  }

  public String getDiffToken() {
    return diffToken;
  }

  public int getNumOfEntries() {
    return numOfEntries;
  }

  public String getErrorMessage() {
    return errorMessage;
  }

  public Integer getRetryTimes() {
    return retryTimes;
  }

  public long getModificationTime() {
    return modificationTime;
  }

  @Nullable
  public List<DiffReportEntryProto> getRetryDiffs() {
    return retryDiffs;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  public Builder toBuilder() {
    return newBuilder()
        .setTaskId(taskId)
        .setCommandId(commandId)
        .setJobworkerId(jobworkerId)
        .setDiffToken(diffToken)
        .setNumOfEntries(numOfEntries)
        .setErrorMessage(errorMessage)
        .setRetryTimes(retryTimes)
        .setModificationTime(modificationTime);
  }

  /**
   * Builder for {@link OmIncrementalReplicationTask}.
   */
  public static class Builder {
    private Long taskId;
    private Long commandId;
    private UUID jobworkerId;
    private String diffToken;
    private int numOfEntries;
    private String errorMessage;
    private int retryTimes;
    private long modificationTime;
    private List<DiffReportEntryProto> retryDiffs;

    public Builder() {
    }

    public Builder setTaskId(long taskId) {
      this.taskId = taskId;
      return this;
    }

    public Builder setCommandId(long commandId) {
      this.commandId = commandId;
      return this;
    }

    public Builder setJobworkerId(UUID jobworkerId) {
      this.jobworkerId = jobworkerId;
      return this;
    }

    public Builder setDiffToken(String diffToken) {
      this.diffToken = diffToken;
      return this;
    }

    public Builder setNumOfEntries(int numOfEntries) {
      this.numOfEntries = numOfEntries;
      return this;
    }

    public Builder setErrorMessage(String errorMessage) {
      this.errorMessage = errorMessage;
      return this;
    }

    public Builder setRetryTimes(int retryTimes) {
      this.retryTimes = retryTimes;
      return this;
    }

    public Builder setModificationTime(long modificationTime) {
      this.modificationTime = modificationTime;
      return this;
    }

    public Builder setRetryDiffs(List<DiffReportEntryProto> retryDiffs) {
      this.retryDiffs = retryDiffs;
      return this;
    }

    public OmIncrementalReplicationTask build() {
      Objects.requireNonNull(taskId);
      Preconditions.checkArgument(taskId > 0);
      Objects.requireNonNull(diffToken);
      Preconditions.checkArgument(modificationTime > 0);

      return new OmIncrementalReplicationTask(
          taskId,
          commandId,
          jobworkerId,
          diffToken,
          numOfEntries,
          errorMessage,
          retryTimes,
          modificationTime,
          retryDiffs
      );
    }
  }

  public IncrementalReplicationTask getProtobuf() {
    IncrementalReplicationTask.Builder builder = IncrementalReplicationTask.newBuilder()
        .setTaskId(taskId)
        .setCommandId(commandId)
        .setDiffToken(diffToken)
        .setNumOfEntries(numOfEntries)
        .setRetryTimes(retryTimes)
        .setModificationTime(modificationTime);

    if (jobworkerId != null) {
      HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
          .setMostSigBits(jobworkerId.getMostSignificantBits())
          .setLeastSigBits(jobworkerId.getLeastSignificantBits())
          .build();
      builder.setJobworkerId(jobworkerUuid);
    }

    if (errorMessage != null) {
      builder.setErrorMsg(errorMessage);
    }

    if (retryDiffs != null) {
      builder.addAllRetryDiffs(retryDiffs);
    }

    return builder.build();
  }

  public static OmIncrementalReplicationTask getFromProtobuf(
      IncrementalReplicationTask incrementalReplicationTask) {
    HddsProtos.UUID uuid = incrementalReplicationTask.getJobworkerId();
    Builder builder = OmIncrementalReplicationTask.newBuilder()
        .setTaskId(incrementalReplicationTask.getTaskId())
        .setCommandId(incrementalReplicationTask.getCommandId())
        .setDiffToken(incrementalReplicationTask.getDiffToken())
        .setNumOfEntries(incrementalReplicationTask.getNumOfEntries())
        .setModificationTime(incrementalReplicationTask.getModificationTime());

    if (incrementalReplicationTask.hasJobworkerId()) {
      builder.setJobworkerId(new UUID(uuid.getMostSigBits(), uuid.getLeastSigBits()));
    }

    if (incrementalReplicationTask.hasErrorMsg()) {
      builder.setErrorMessage(incrementalReplicationTask.getErrorMsg());
    }

    if (incrementalReplicationTask.hasRetryTimes()) {
      builder.setRetryTimes(incrementalReplicationTask.getRetryTimes());
    }

    if (incrementalReplicationTask.getRetryDiffsCount() > 0) {
      builder.setRetryDiffs(incrementalReplicationTask.getRetryDiffsList());
    }

    return builder.build();
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    OmIncrementalReplicationTask that = (OmIncrementalReplicationTask) o;
    return taskId == that.taskId && commandId == that.commandId && numOfEntries == that.numOfEntries &&
        retryTimes == that.retryTimes &&
        Objects.equals(jobworkerId, that.jobworkerId) &&
        Objects.equals(diffToken, that.diffToken) && Objects.equals(errorMessage, that.errorMessage) &&
        Objects.equals(modificationTime, that.modificationTime) &&
        Objects.equals(retryDiffs, that.retryDiffs);
  }

  @Override
  public int hashCode() {
    return Objects.hash(taskId, commandId, jobworkerId, diffToken, numOfEntries, errorMessage,
        retryTimes, modificationTime, retryDiffs);
  }

  @Override
  public String toString() {
    return "OmIncrementalReplicationTask{" +
        "taskId= " + taskId +
        ", commandId=" + commandId +
        ", jobworkerId=" + jobworkerId +
        ", diffToken='" + diffToken + '\'' +
        ", numOfEntries=" + numOfEntries +
        ", errorMessage='" + errorMessage + '\'' +
        ", retryTimes=" + retryTimes +
        ", modificationTime=" + modificationTime +
        ", retryDiffs=" + retryDiffs +
        '}';
  }
}
