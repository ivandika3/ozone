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

package org.apache.hadoop.ozone.jobworker.commands;

import java.util.Objects;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerBucketReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto.Type;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;

/**
 * Bucket replication task command.
 */
public final class BucketReplicationTaskCommand extends
    OMJobworkerCommand<JobworkerBucketReplicationTaskCommandProto> {
  private final long taskId;
  private final String replicationId;
  private final String sourceOmServiceId;
  private final String sourceVolume;
  private final String sourceBucket;
  private final String targetOmServiceId;
  private final String targetVolumeName;
  private final String targetBucketName;

  private final BucketReplicationStage bucketReplicationStage;

  // One of
  private final InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand;
  private final IncrementalReplicationTaskCommand incrementalReplicationTaskCommand;
  private final LiveReplicationTaskCommand liveReplicationTaskCommand;

  // This is the current retry count for this particular command which will be used
  // to distinguish between an initial replication command and a retry command
  private final int retryCount;

  @SuppressWarnings("checkstyle:ParameterNumber")
  private BucketReplicationTaskCommand(long taskId, String replicationId, String sourceOmServiceId,
      String sourceVolume, String sourceBucket, String targetOmServiceId,
      String targetVolumeName, String targetBucketName,
      BucketReplicationStage bucketReplicationStage,
      InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand,
      IncrementalReplicationTaskCommand incrementalReplicationTaskCommand,
      LiveReplicationTaskCommand liveReplicationTaskCommand, int retryCount) {
    super();
    this.taskId = taskId;
    this.replicationId = replicationId;
    this.sourceOmServiceId = sourceOmServiceId;
    this.sourceVolume = sourceVolume;
    this.sourceBucket = sourceBucket;
    this.targetOmServiceId = targetOmServiceId;
    this.targetVolumeName = targetVolumeName;
    this.targetBucketName = targetBucketName;
    this.bucketReplicationStage = bucketReplicationStage;
    this.initialBatchReplicationTaskCommand = initialBatchReplicationTaskCommand;
    this.incrementalReplicationTaskCommand = incrementalReplicationTaskCommand;
    this.liveReplicationTaskCommand = liveReplicationTaskCommand;
    this.retryCount = retryCount;
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private BucketReplicationTaskCommand(long taskId, String replicationId, long commandId, String sourceOmServiceId,
      String sourceVolume, String sourceBucket, String targetOmServiceId,
      String targetVolumeName, String targetBucketName,
      BucketReplicationStage bucketReplicationStage,
      InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand,
      IncrementalReplicationTaskCommand incrementalReplicationTaskCommand,
      LiveReplicationTaskCommand liveReplicationTaskCommand, int retryCount) {
    super(commandId);
    this.taskId = taskId;
    this.replicationId = replicationId;
    this.sourceOmServiceId = sourceOmServiceId;
    this.sourceVolume = sourceVolume;
    this.sourceBucket = sourceBucket;
    this.targetOmServiceId = targetOmServiceId;
    this.targetVolumeName = targetVolumeName;
    this.targetBucketName = targetBucketName;
    this.bucketReplicationStage = bucketReplicationStage;
    this.initialBatchReplicationTaskCommand = initialBatchReplicationTaskCommand;
    this.incrementalReplicationTaskCommand = incrementalReplicationTaskCommand;
    this.liveReplicationTaskCommand = liveReplicationTaskCommand;
    this.retryCount = retryCount;
  }

  public long getTaskId() {
    return taskId;
  }

  public String getReplicationId() {
    return replicationId;
  }

  public BucketReplicationStage getBucketReplicationStage() {
    return bucketReplicationStage;
  }

  public String getSourceOmServiceId() {
    return sourceOmServiceId;
  }

  public String getSourceVolume() {
    return sourceVolume;
  }

  public String getSourceBucket() {
    return sourceBucket;
  }

  public String getTargetOmServiceId() {
    return targetOmServiceId;
  }

  public String getTargetVolumeName() {
    return targetVolumeName;
  }

  public String getTargetBucketName() {
    return targetBucketName;
  }

  public int getRetryCount() {
    return retryCount;
  }

  // TODO(BR): We can unify the getters method to simply return the command for the bucket replication stage
  public InitialBatchReplicationTaskCommand getInitialBatchReplicationTaskCommand() {
    return initialBatchReplicationTaskCommand;
  }

  public IncrementalReplicationTaskCommand getIncrementalReplicationTaskCommand() {
    return incrementalReplicationTaskCommand;
  }

  public LiveReplicationTaskCommand getLiveReplicationTaskCommand() {
    return liveReplicationTaskCommand;
  }

  /**
   * Builder for {@link BucketReplicationTaskCommand}.
   */
  public static class Builder {
    private Long taskId;
    private String replicationId;
    private Long commandId;
    private String sourceOmServiceId;
    private String sourceVolume;
    private String sourceBucket;
    private String targetOmServiceId;
    private String targetVolumeName;
    private String targetBucketName;
    private BucketReplicationStage bucketReplicationStage;

    private InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand;
    private IncrementalReplicationTaskCommand incrementalReplicationTaskCommand;
    private LiveReplicationTaskCommand liveReplicationTaskCommand;

    private int retryCount;

    public Builder() {
    }

    public Builder setTaskId(Long taskId) {
      this.taskId = taskId;
      return this;
    }

    public Builder setReplicationId(String replicationId) {
      this.replicationId = replicationId;
      return this;
    }

    public Builder setCommandId(Long commandId) {
      this.commandId = commandId;
      return this;
    }

    public Builder setSourceOmServiceId(String sourceOmServiceId) {
      this.sourceOmServiceId = sourceOmServiceId;
      return this;
    }

    public Builder setSourceVolume(String sourceVolume) {
      this.sourceVolume = sourceVolume;
      return this;
    }

    public Builder setSourceBucket(String sourceBucket) {
      this.sourceBucket = sourceBucket;
      return this;
    }

    public Builder setTargetOmServiceId(String targetOmServiceId) {
      this.targetOmServiceId = targetOmServiceId;
      return this;
    }

    public Builder setTargetVolumeName(String targetVolumeName) {
      this.targetVolumeName = targetVolumeName;
      return this;
    }

    public Builder setTargetBucketName(String targetBucketName) {
      this.targetBucketName = targetBucketName;
      return this;
    }

    public Builder setBucketReplicationStage(BucketReplicationStage bucketReplicationStage) {
      this.bucketReplicationStage = bucketReplicationStage;
      return this;
    }

    public Builder setInitialBatchReplicationTaskCommand(
        InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand) {
      this.initialBatchReplicationTaskCommand = initialBatchReplicationTaskCommand;
      return this;
    }

    public Builder setIncrementalReplicationTaskCommand(
        IncrementalReplicationTaskCommand incrementalReplicationTaskCommand) {
      this.incrementalReplicationTaskCommand = incrementalReplicationTaskCommand;
      return this;
    }

    public Builder setLiveReplicationTaskCommand(
        LiveReplicationTaskCommand liveReplicationTaskCommand) {
      this.liveReplicationTaskCommand = liveReplicationTaskCommand;
      return this;
    }

    public Builder setRetryCount(int retryCount) {
      this.retryCount = retryCount;
      return this;
    }

    public BucketReplicationTaskCommand build() {
      Objects.requireNonNull(taskId);
      Objects.requireNonNull(replicationId);
      Objects.requireNonNull(sourceOmServiceId);
      Objects.requireNonNull(sourceVolume);
      Objects.requireNonNull(sourceBucket);
      Objects.requireNonNull(targetOmServiceId);
      Objects.requireNonNull(targetVolumeName);
      Objects.requireNonNull(targetBucketName);

      Objects.requireNonNull(bucketReplicationStage);

      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        Objects.requireNonNull(initialBatchReplicationTaskCommand);
        break;
      case INCREMENTAL_REPLICATION:
        Objects.requireNonNull(incrementalReplicationTaskCommand);
        break;
      case LIVE_REPLICATION:
        Objects.requireNonNull(liveReplicationTaskCommand);
        break;
      default:
        break;
      }

      if (commandId != null) {
        return new BucketReplicationTaskCommand(taskId, replicationId, commandId, sourceOmServiceId, sourceVolume,
            sourceBucket, targetOmServiceId, targetVolumeName, targetBucketName, bucketReplicationStage,
            initialBatchReplicationTaskCommand, incrementalReplicationTaskCommand, liveReplicationTaskCommand,
            retryCount);
      } else {
        return new BucketReplicationTaskCommand(taskId, replicationId, sourceOmServiceId, sourceVolume, sourceBucket,
            targetOmServiceId, targetVolumeName, targetBucketName, bucketReplicationStage,
            initialBatchReplicationTaskCommand, incrementalReplicationTaskCommand, liveReplicationTaskCommand,
            retryCount);
      }
    }
  }

  @Override
  public Type getType() {
    return Type.bucketReplicationTaskCommand;
  }

  @Override
  public JobworkerBucketReplicationTaskCommandProto getProto() {
    JobworkerBucketReplicationTaskCommandProto.Builder builder =
        JobworkerBucketReplicationTaskCommandProto.newBuilder()
            .setTaskId(taskId)
            .setReplicationId(replicationId)
            .setCommandId(getId())
            .setSourceOmServiceId(sourceOmServiceId)
            .setSourceVolume(sourceVolume)
            .setSourceBucket(sourceBucket)
            .setTargetOmServiceId(targetOmServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStage(bucketReplicationStage.toProto())
            .setRetryCount(retryCount);

    if (initialBatchReplicationTaskCommand != null) {
      builder.setInitialBatchReplicationTaskCommand(initialBatchReplicationTaskCommand.getProto());
    }

    if (incrementalReplicationTaskCommand != null) {
      builder.setIncrementalReplicationTaskCommand(incrementalReplicationTaskCommand.getProto());
    }

    if (liveReplicationTaskCommand != null) {
      builder.setLiveReplicationTaskCommand(liveReplicationTaskCommand.getProto());
    }

    return builder.build();
  }

  public OmBucketReplicationArgs toBucketReplicationArgs() {
    return OmBucketReplicationArgs.newBuilder()
        .setVolumeName(sourceVolume)
        .setBucketName(sourceBucket)
        .setTargetServiceId(targetOmServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();
  }
}
