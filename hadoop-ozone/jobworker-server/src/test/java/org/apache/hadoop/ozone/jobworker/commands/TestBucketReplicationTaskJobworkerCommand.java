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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerBucketReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerIncrementalReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerInitialBatchReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link BucketReplicationTaskJobworkerCommand}.
 */
public class TestBucketReplicationTaskJobworkerCommand {

  @Test
  void testFromOMCommand() {
    // Setup test data
    String bucketReplicationId = UUID.randomUUID().toString();
    long taskId = 123L;
    long commandId = 456L;
    String sourceOmServiceId = "source-om-service";
    String sourceVolume = "sourceVolume";
    String sourceBucket = "sourceBucket";
    String targetOmServiceId = "targetServiceId";
    String targetVolumeName = "targetVolumeName";
    String targetBucketName = "targetBucketName";
    String sourceSnapshot = "source-snapshot";
    String snapshotKeyPrefix = ".snapshot/source-snapshot/";
    String startKey = "startKey";
    int numOfEntries = 10;
    int retryCount = 1;

    long term = 2L;
    long expirationMs = System.currentTimeMillis() + 120000;

    JobworkerInitialBatchReplicationTaskCommandProto batchReplicationTaskCommandProto =
        JobworkerInitialBatchReplicationTaskCommandProto.newBuilder()
            .setSourceSnapshot(sourceSnapshot)
            .setSnapshotKeyPrefix(snapshotKeyPrefix)
            .setStartKey(startKey)
            .setNumOfEntries(numOfEntries)
            .build();

    JobworkerBucketReplicationTaskCommandProto batchReplicationTaskProto =
        JobworkerBucketReplicationTaskCommandProto.newBuilder()
            .setReplicationId(bucketReplicationId)
            .setTaskId(taskId)
            .setCommandId(commandId)
            .setSourceOmServiceId(sourceOmServiceId)
            .setSourceVolume(sourceVolume)
            .setSourceBucket(sourceBucket)
            .setTargetOmServiceId(targetOmServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION.toProto())
            .setInitialBatchReplicationTaskCommand(batchReplicationTaskCommandProto)
            .setRetryCount(retryCount)
            .build();

    // Create command from OM command proto
    OMJobworkerCommandProto omCommandProto = OMJobworkerCommandProto.newBuilder()
        .setCommandType(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand)
        .setExpirationTimestampMs(expirationMs)
        .setJobworkerBucketReplicationTaskCommand(batchReplicationTaskProto)
        .build();

    BucketReplicationTaskJobworkerCommand command = BucketReplicationTaskJobworkerCommand.fromOMCommand(
        omCommandProto, sourceOmServiceId, term);

    // verify properties
    verifyProperties(batchReplicationTaskProto, term, sourceOmServiceId, expirationMs, command);
    assertNull(command.getIncrementalReplicationTaskCommand());

    JobworkerIncrementalReplicationTaskCommandProto incrementalReplicationTaskCommandProto =
        JobworkerIncrementalReplicationTaskCommandProto.newBuilder()
            .setFromSnapshot("source-snapshot")
            .setToSnapshot("current-snapshot")
            .setToken("token")
            .setPageSize(10)
            .setForceFullDiff(false)
            .setDisableNativeDiff(false)
            .build();

    JobworkerBucketReplicationTaskCommandProto incrementalReplicationTaskProto =
        JobworkerBucketReplicationTaskCommandProto.newBuilder()
            .setReplicationId(bucketReplicationId)
            .setTaskId(taskId)
            .setCommandId(commandId)
            .setSourceOmServiceId(sourceOmServiceId)
            .setSourceVolume(sourceVolume)
            .setSourceBucket(sourceBucket)
            .setTargetOmServiceId(targetOmServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStage(BucketReplicationStage.INCREMENTAL_REPLICATION.toProto())
            .setIncrementalReplicationTaskCommand(incrementalReplicationTaskCommandProto)
            .setRetryCount(retryCount)
            .build();

    // The envelope cmdId set by OM is used as the command ID
    omCommandProto = OMJobworkerCommandProto.newBuilder()
        .setCommandType(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand)
        .setExpirationTimestampMs(expirationMs)
        .setCmdId(commandId)
        .setJobworkerBucketReplicationTaskCommand(incrementalReplicationTaskProto)
        .build();

    command = BucketReplicationTaskJobworkerCommand.fromOMCommand(
        omCommandProto, sourceOmServiceId, term);

    verifyProperties(incrementalReplicationTaskProto, term, sourceOmServiceId, expirationMs, command);
    assertNull(command.getInitialBatchReplicationTaskCommand());
  }

  @Test
  void testCommandExpiration() {
    // Create command with past expiration time
    long pastTime = System.currentTimeMillis() - 1000;

    JobworkerBucketReplicationTaskCommandProto bucketReplicationTaskCommandProto =
        JobworkerBucketReplicationTaskCommandProto.newBuilder()
            .setReplicationId(UUID.randomUUID().toString())
            .setTaskId(123)
            .setCommandId(10)
            .setSourceOmServiceId("sourceOmService")
            .setSourceVolume("sourceVolume")
            .setSourceBucket("sourceBucket")
            .setTargetOmServiceId("targetOmServiceId")
            .setTargetVolumeName("targetVolumeName")
            .setTargetBucketName("targetBucketName")
            .setBucketReplicationStage(BucketReplicationStage.INCREMENTAL_REPLICATION.toProto())
            .setRetryCount(1)
            .build();

    OMJobworkerCommandProto omCommandProto = OMJobworkerCommandProto.newBuilder()
        .setCommandType(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand)
        .setExpirationTimestampMs(pastTime)
        .setJobworkerBucketReplicationTaskCommand(bucketReplicationTaskCommandProto)
        .build();

    BucketReplicationTaskJobworkerCommand command = BucketReplicationTaskJobworkerCommand.fromOMCommand(omCommandProto,
         "sourceOmServiceId", 2);
    assertTrue(command.hasExpired(System.currentTimeMillis()));

    long futureTime = System.currentTimeMillis() + 60000;

    omCommandProto = OMJobworkerCommandProto.newBuilder()
        .setCommandType(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand)
        .setExpirationTimestampMs(futureTime)
        .setJobworkerBucketReplicationTaskCommand(bucketReplicationTaskCommandProto)
        .build();

    command = BucketReplicationTaskJobworkerCommand.fromOMCommand(omCommandProto, "sourceOmServiceId", 2);
    assertFalse(command.hasExpired(System.currentTimeMillis()));
  }

  private void verifyProperties(JobworkerBucketReplicationTaskCommandProto expectedProto, long expectedTerm,
      String expectedServiceId, long expectedExpirationTimestamp,
      BucketReplicationTaskJobworkerCommand command) {
    assertEquals(expectedTerm, command.getTerm());
    assertEquals(expectedServiceId, command.getOmServiceId());
    assertEquals(expectedExpirationTimestamp, command.getExpirationTimestampMs());
    assertEquals(expectedProto.getTaskId(), command.getTaskId());
    assertEquals(expectedProto.getCommandId(), command.getId());
    assertEquals(expectedProto.getReplicationId(), command.getBucketReplicationId());
    assertEquals(expectedProto.getSourceOmServiceId(), command.getSourceOmServiceId());
    assertEquals(expectedProto.getSourceVolume(), command.getSourceVolume());
    assertEquals(expectedProto.getSourceBucket(), command.getSourceBucket());
    assertEquals(expectedProto.getTargetOmServiceId(), command.getTargetOMServiceId());
    assertEquals(expectedProto.getTargetVolumeName(), command.getTargetVolumeName());
    assertEquals(expectedProto.getTargetBucketName(), command.getTargetBucketName());
    assertEquals(expectedProto.getBucketReplicationStage(), command.getBucketReplicationStage());
    assertEquals(expectedProto.getRetryCount(), command.getRetryCount());
    assertEquals(expectedProto, command.getProto());
  }
}
