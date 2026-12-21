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
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto2Codec;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BatchReplicationTask;

/**
 * Batch replication task.
 */
public final class OmBatchReplicationTask {
  private static final Codec<OmBatchReplicationTask> CODEC = new DelegatedCodec<>(
      Proto2Codec.get(BatchReplicationTask.getDefaultInstance()),
      OmBatchReplicationTask::getFromProtobuf,
      OmBatchReplicationTask::getProtobuf,
      OmBatchReplicationTask.class);

  private final long taskId;
  private final long commandId;
  private UUID jobworkerId;

  private final String startKey;
  private final int numOfEntries;

  // TODO(BR): This error message can be populated with CommandResultCode instead
  private String errorMessage;
  private final int retryTimes;

  private final long modificationTime;

  @Nullable
  private List<String> retryKeys;

  @SuppressWarnings("checkstyle:ParameterNumber")
  private OmBatchReplicationTask(long taskId, long commandId, UUID jobworkerId, String startKey,
      int numOfEntries, String errorMessage, int retryTimes, long modificationTime, @Nullable List<String> retryKeys) {
    this.taskId = taskId;
    this.commandId = commandId;
    this.jobworkerId = jobworkerId;
    this.startKey = startKey;
    this.numOfEntries = numOfEntries;
    this.errorMessage = errorMessage;
    this.retryTimes = retryTimes;
    this.modificationTime = modificationTime;
    this.retryKeys = retryKeys;
  }

  public static Codec<OmBatchReplicationTask> getCodec() {
    return CODEC;
  }

  public long getTaskId() {
    return taskId;
  }

  public long getCommandId() {
    return commandId;
  }

  public String getStartKey() {
    return startKey;
  }

  public int getNumOfEntries() {
    return numOfEntries;
  }

  public UUID getJobworkerId() {
    return jobworkerId;
  }

  public String getErrorMessage() {
    return errorMessage;
  }

  public void setErrorMessage(String errorMessage) {
    this.errorMessage = errorMessage;
  }

  public int getRetryTimes() {
    return retryTimes;
  }

  public long getModificationTime() {
    return modificationTime;
  }

  @Nullable
  public List<String> getRetryKeys() {
    return retryKeys;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  public Builder toBuilder() {
    return newBuilder()
        .setTaskId(taskId)
        .setCommandId(commandId)
        .setJobworkerId(jobworkerId)
        .setStartKey(startKey)
        .setNumOfEntries(numOfEntries)
        .setErrorMessage(errorMessage)
        .setRetryTimes(retryTimes)
        .setModificationTime(modificationTime);
  }

  /**
   * Builder for {@link OmBatchReplicationTask}.
   */
  public static class Builder {
    private Long taskId;
    private Long commandId;
    private UUID jobworkerId;
    private String startKey;
    private int numOfEntries;
    private String errorMessage;
    private int retryTimes;
    private long modificationTime;
    private List<String> retryKeys;

    public Builder() {
    }

    public Builder setTaskId(Long taskId) {
      this.taskId = taskId;
      return this;
    }

    public Builder setCommandId(Long commandId) {
      this.commandId = commandId;
      return this;
    }

    public Builder setJobworkerId(UUID jobworkerId) {
      this.jobworkerId = jobworkerId;
      return this;
    }

    public Builder setStartKey(String startKey) {
      this.startKey = startKey;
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

    public Builder setRetryKeys(List<String> retryKeys) {
      this.retryKeys = retryKeys;
      return this;
    }

    public OmBatchReplicationTask build() {
      Objects.requireNonNull(taskId);
      Preconditions.checkArgument(taskId > 0);
      Objects.requireNonNull(startKey);
      Preconditions.checkArgument(modificationTime > 0);

      return new OmBatchReplicationTask(
          taskId,
          commandId,
          jobworkerId,
          startKey,
          numOfEntries,
          errorMessage,
          retryTimes,
          modificationTime,
          retryKeys
      );
    }
  }

  public BatchReplicationTask getProtobuf() {
    BatchReplicationTask.Builder builder = BatchReplicationTask.newBuilder()
        .setTaskId(taskId)
        .setCommandId(commandId)
        .setStartKey(startKey)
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

    if (retryKeys != null) {
      builder.addAllRetryKeys(retryKeys);
    }

    return builder.build();

  }

  public static OmBatchReplicationTask getFromProtobuf(BatchReplicationTask batchReplicationTask) {
    HddsProtos.UUID uuid = batchReplicationTask.getJobworkerId();
    Builder builder = OmBatchReplicationTask.newBuilder()
        .setTaskId(batchReplicationTask.getTaskId())
        .setCommandId(batchReplicationTask.getCommandId())
        .setStartKey(batchReplicationTask.getStartKey())
        .setNumOfEntries(batchReplicationTask.getNumOfEntries())
        .setModificationTime(batchReplicationTask.getModificationTime());

    if (batchReplicationTask.hasJobworkerId()) {
      builder.setJobworkerId(new UUID(uuid.getMostSigBits(), uuid.getLeastSigBits()));
    }

    if (batchReplicationTask.hasErrorMsg()) {
      builder.setErrorMessage(batchReplicationTask.getErrorMsg());
    }

    if (batchReplicationTask.hasRetryTimes()) {
      builder.setRetryTimes(batchReplicationTask.getRetryTimes());
    }

    if (batchReplicationTask.getRetryKeysCount() > 0) {
      builder.setRetryKeys(batchReplicationTask.getRetryKeysList());
    }

    return builder.build();
  }

  // TODO: Review the equals and hashCode logic
  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    OmBatchReplicationTask that = (OmBatchReplicationTask) o;
    return taskId == that.taskId && numOfEntries == that.numOfEntries && Objects.equals(commandId, that.commandId) &&
        Objects.equals(jobworkerId, that.jobworkerId) &&
        Objects.equals(startKey, that.startKey) && Objects.equals(errorMessage, that.errorMessage) &&
        Objects.equals(retryTimes, that.retryTimes) && Objects.equals(modificationTime, that.modificationTime) &&
        Objects.equals(retryKeys, that.retryKeys);
  }

  @Override
  public int hashCode() {
    return Objects.hash(taskId, commandId, jobworkerId, startKey, numOfEntries, errorMessage,
        retryTimes, modificationTime, retryKeys);
  }

  @Override
  public String toString() {
    return "OmBatchReplicationTask{" +
        "taskId=" + taskId +
        ", commandId=" + commandId +
        ", jobworkerId=" + jobworkerId +
        ", startKey='" + startKey + '\'' +
        ", numOfEntries=" + numOfEntries +
        ", errorMessage='" + errorMessage + '\'' +
        ", retryTimes=" + retryTimes +
        ", modificationTime=" + modificationTime +
        ", retryKeys=" + retryKeys +
        '}';
  }
}
