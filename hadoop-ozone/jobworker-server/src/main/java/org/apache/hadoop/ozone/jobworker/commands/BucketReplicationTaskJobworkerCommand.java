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

import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerBucketReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerIncrementalReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerInitialBatchReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.BucketReplicationStageProto;

/**
 * Bucket replication task command decoded from the OM command envelope.
 */
public final class BucketReplicationTaskJobworkerCommand extends
    JobworkerCommand<JobworkerBucketReplicationTaskCommandProto> {

  private final JobworkerBucketReplicationTaskCommandProto taskCommandProto;

  private final AtomicInteger retryCount;

  private BucketReplicationTaskJobworkerCommand(long id, String omServiceId, long term,
      long expirationTimestampMs, JobworkerBucketReplicationTaskCommandProto taskCommandProto,
      int retryCount) {
    super(id, omServiceId, term, expirationTimestampMs);
    this.taskCommandProto = taskCommandProto;
    this.retryCount = new AtomicInteger(retryCount);
  }

  /**
   * Factory method to create command from OM command proto.
   */
  public static BucketReplicationTaskJobworkerCommand fromOMCommand(
      OMJobworkerCommandProto omCommandProto, String omServiceId, long term) {

    if (!omCommandProto.hasJobworkerBucketReplicationTaskCommand()) {
      throw new IllegalArgumentException("Missing bucket replication task command proto");
    }

    JobworkerBucketReplicationTaskCommandProto replicationTaskCommandProto =
        omCommandProto.getJobworkerBucketReplicationTaskCommand();

    long expiration = omCommandProto.hasExpirationTimestampMs() ?
        omCommandProto.getExpirationTimestampMs() : 0;
    // The command status is tracked by the envelope cmdId, which OM sets to the commandId of the task command
    long commandId = omCommandProto.hasCmdId() ? omCommandProto.getCmdId() : replicationTaskCommandProto.getCommandId();

    return new BucketReplicationTaskJobworkerCommand(commandId, omServiceId, term, expiration,
        replicationTaskCommandProto, replicationTaskCommandProto.getRetryCount());
  }

  @Override
  public OMJobworkerCommandProto.Type getType() {
    return OMJobworkerCommandProto.Type.bucketReplicationTaskCommand;
  }

  @Override
  public JobworkerBucketReplicationTaskCommandProto getProto() {
    return taskCommandProto.toBuilder()
        .setRetryCount(retryCount.get())
        .build();
  }

  /**
   * Increment retry count and return new count.
   */
  public int incrementRetryCount() {
    return retryCount.incrementAndGet();
  }

  /**
   * Get current retry count.
   */
  public int getRetryCount() {
    return retryCount.get();
  }

  public long getTaskId() {
    return taskCommandProto.getTaskId();
  }

  public String getBucketReplicationId() {
    return taskCommandProto.getReplicationId();
  }

  public String getSourceOmServiceId() {
    return taskCommandProto.getSourceOmServiceId();
  }

  public String getSourceVolume() {
    return taskCommandProto.getSourceVolume();
  }

  public String getSourceBucket() {
    return taskCommandProto.getSourceBucket();
  }

  public String getTargetOMServiceId() {
    return taskCommandProto.getTargetOmServiceId();
  }

  public String getTargetVolumeName() {
    return taskCommandProto.getTargetVolumeName();
  }

  public String getTargetBucketName() {
    return taskCommandProto.getTargetBucketName();
  }

  public BucketReplicationStageProto getBucketReplicationStage() {
    return taskCommandProto.getBucketReplicationStage();
  }

  /**
   * Returns the initial batch replication task command, or null if it is not specified.
   */
  public JobworkerInitialBatchReplicationTaskCommandProto getInitialBatchReplicationTaskCommand() {
    return taskCommandProto.hasInitialBatchReplicationTaskCommand() ?
        taskCommandProto.getInitialBatchReplicationTaskCommand() : null;
  }

  /**
   * Returns the incremental replication task command, or null if it is not specified.
   */
  public JobworkerIncrementalReplicationTaskCommandProto getIncrementalReplicationTaskCommand() {
    return taskCommandProto.hasIncrementalReplicationTaskCommand() ?
        taskCommandProto.getIncrementalReplicationTaskCommand() : null;
  }

  @Override
  public String toString() {
    return "BucketReplicationTaskJobworkerCommand{" +
        "replicationId=" + getBucketReplicationId() +
        ", bucketReplicationStage=" + getBucketReplicationStage() +
        ", taskId=" + getTaskId() +
        ", commandId=" + getId() +
        ", sourceOmServiceId=" + getSourceOmServiceId() +
        ", sourceVolume=" + getSourceVolume() +
        ", sourceBucket=" + getSourceBucket() +
        ", targetOmServiceId=" + getTargetOMServiceId() +
        ", targetVolume=" + getTargetVolumeName() +
        ", targetBucket=" + getTargetBucketName() +
        '}';
  }
}
