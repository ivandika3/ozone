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

package org.apache.hadoop.ozone.om.request.sync;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.hdds.HddsIdFactory;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.BucketReplicationStageProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto.DiffTypeProto;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BatchReplicationTask;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskUpdateRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskUpdateResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.IncrementalReplicationTask;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateType;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for {@link OMBucketReplicationTaskUpdateRequest}.
 */
public class TestOMBucketReplicationTaskUpdateRequest extends TestBucketReplicationRequest {

  private static final int ENTRIES_PER_COMMAND = 10;

  public static Stream<Arguments> replicationStage() {
    return Stream.of(
        arguments(BucketReplicationStage.BATCH_REPLICATION),
        arguments(BucketReplicationStage.INCREMENTAL_REPLICATION)
    );
  }

  @Test
  void testPreExecute() throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    String bucketReplicationId = UUID.randomUUID().toString();
    List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();

    BatchReplicationTask batchReplicationTask = BatchReplicationTask.newBuilder()
        .setTaskId(HddsIdFactory.getLongId())
        .setStartKey("")
        .setNumOfEntries(10)
        .setRetryTimes(0)
        .setModificationTime(Time.now())
        .build();
    taskUpdateEntries.add(TaskUpdateEntry.newBuilder()
        .setBatchReplicationTask(batchReplicationTask).build());

    doPreExecute(bucketReplicationArgs, bucketReplicationId,
        BucketReplicationStageProto.BATCH_REPLICATION, TaskUpdateType.PENDING, taskUpdateEntries);
  }

  @Test
  void testPreExecuteWithInvalidTasks() throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    String bucketReplicationId = UUID.randomUUID().toString();
    final List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();

    BatchReplicationTask batchReplicationTask = BatchReplicationTask.newBuilder()
        .setTaskId(HddsIdFactory.getLongId())
        .setStartKey("")
        .setNumOfEntries(10)
        .setRetryTimes(0)
        .setModificationTime(Time.now())
        .build();

    taskUpdateEntries.add(TaskUpdateEntry.newBuilder()
        .setBatchReplicationTask(batchReplicationTask).build());
    OMException omException = assertThrows(OMException.class,
        () -> doPreExecute(bucketReplicationArgs, bucketReplicationId,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION, TaskUpdateType.PENDING, taskUpdateEntries));
    assertEquals(ResultCodes.REPLICATION_TASK_UPDATE_FAILS, omException.getResult());

    IncrementalReplicationTask incrementalReplicationTask = IncrementalReplicationTask.newBuilder()
        .setTaskId(HddsIdFactory.getLongId())
        .setDiffToken("")
        .setNumOfEntries(10)
        .setRetryTimes(0)
        .setModificationTime(Time.now())
        .build();

    final List<TaskUpdateEntry> mixedTaskUpdateEntries = Arrays.asList(
        TaskUpdateEntry.newBuilder().setBatchReplicationTask(batchReplicationTask)
            .setIncrementalReplicationTask(incrementalReplicationTask).build(),
        TaskUpdateEntry.newBuilder().setBatchReplicationTask(batchReplicationTask).build()
    );

    omException = assertThrows(OMException.class, () -> doPreExecute(bucketReplicationArgs, bucketReplicationId,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION, TaskUpdateType.PENDING, mixedTaskUpdateEntries));
    assertEquals(ResultCodes.REPLICATION_TASK_UPDATE_FAILS, omException.getResult());
  }

  @Test
  void testPreExecuteWithUnsupportedReplicationStage() throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    String bucketReplicationId = UUID.randomUUID().toString();
    List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();
    OMException omException = assertThrows(OMException.class,
        () -> doPreExecute(bucketReplicationArgs, bucketReplicationId,
        BucketReplicationStageProto.LIVE_REPLICATION, TaskUpdateType.PENDING, taskUpdateEntries));
    assertEquals(ResultCodes.REPLICATION_TASK_UPDATE_FAILS, omException.getResult());
    assertThrows(IllegalArgumentException.class, () -> doPreExecute(bucketReplicationArgs, bucketReplicationId,
        BucketReplicationStageProto.INVALID_REPLICATION_STAGE, TaskUpdateType.PENDING, taskUpdateEntries));
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCachePendingTaskUpdate(BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));


    final int numOfPendingTasks = 5;
    List<TaskUpdateEntry> taskUpdateEntries = getTaskUpdateEntries(bucketReplicationStage,
        numOfPendingTasks);

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.PENDING, taskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());

    verifyTaskUpdates(bucketReplicationStage, bucketReplicationId, TaskStatus.PENDING.name(), taskUpdateEntries);
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheExecutingTaskUpdate(BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> pendingTaskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<Long> oldTaskIds = new ArrayList<>();
    List<OmBucketReplicationTaskKey> pendingTaskKeys = new ArrayList<>();
    // Persist PENDING tasks
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : pendingTaskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        oldTaskIds.add(omBatchReplicationTask.getTaskId());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.PENDING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        pendingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : pendingTaskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        oldTaskIds.add(omIncrementalReplicationTask.getTaskId());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.PENDING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        pendingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    // Create executing command update entries with the new commandID
    List<TaskUpdateEntry> executingTaskUpdateEntries = new ArrayList<>();
    for (TaskUpdateEntry taskUpdateEntry : pendingTaskUpdateEntries) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        executingTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
            .setBatchReplicationTask(
                taskUpdateEntry.getBatchReplicationTask().toBuilder().build()
            ).build()
        );
        break;
      case INCREMENTAL_REPLICATION:
        executingTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry.getIncrementalReplicationTask().toBuilder().build()
                ).build()
        );
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.EXECUTING, executingTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());

    // Check the executing commands are sent properly
    verifyTaskUpdates(bucketReplicationStage, bucketReplicationId, TaskStatus.EXECUTING.name(),
        executingTaskUpdateEntries);

    // Check that all the pending commands do not exist since they have been moved to the executing commands
    for (OmBucketReplicationTaskKey pendingTaskKey: pendingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertFalse(omMetadataManager.getBatchReplicationTaskTable().isExist(pendingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertFalse(omMetadataManager.getIncrementalReplicationTaskTable().isExist(pendingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.PENDING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.PENDING.name(),
        Integer.MAX_VALUE).isEmpty());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheExecutingTaskUpdateNoPendingTask(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> pendingTaskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    // We don't persist the PENDING commands, which will trigger the exceptions

    List<TaskUpdateEntry> executingTaskUpdateEntries = new ArrayList<>();
    for (TaskUpdateEntry taskUpdateEntry : pendingTaskUpdateEntries) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        executingTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry.getBatchReplicationTask().toBuilder().build()
                ).build()
        );
        break;
      case INCREMENTAL_REPLICATION:
        executingTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry.getIncrementalReplicationTask().toBuilder().build()
                ).build()
        );
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.EXECUTING, executingTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    BucketReplicationTaskUpdateResponse response = omResponse.getBucketReplicationTaskUpdateResponse();
    assertNotNull(response);
    assertFalse(omResponse.getSuccess());
    assertEquals(Status.PARTIAL_TASK_UPDATE, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
    assertEquals(numOfTasks, response.getErrorTaskIdsCount());
    assertFalse(response.getStatus());

    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.PENDING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.PENDING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheSucceededTaskUpdate(BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    // Persist EXECUTING tasks
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.SUCCEEDED, taskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());

    // Since succeeded commands are not persisted currently, we skip this check
//    verifyTaskUpdates(bucketReplicationStage, bucketReplicationId, Status.SUCCEEDED.name(),
//        taskUpdateEntries);

    // Check that all the executing commands do not exist since they have been removed
    for (OmBucketReplicationTaskKey executingTaskKey: executingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertFalse(omMetadataManager.getBatchReplicationTaskTable().isExist(executingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertFalse(omMetadataManager.getIncrementalReplicationTaskTable().isExist(executingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.SUCCEEDED.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.SUCCEEDED.name(),
        Integer.MAX_VALUE).isEmpty());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheSucceededTaskUpdateNoExecutingTask(BucketReplicationStage bucketReplicationStage)
      throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    // We don't persist executing tasks, which will trigger exceptions

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.SUCCEEDED, taskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    BucketReplicationTaskUpdateResponse response = omResponse.getBucketReplicationTaskUpdateResponse();
    assertNotNull(response);
    assertFalse(omResponse.getSuccess());
    assertEquals(Status.PARTIAL_TASK_UPDATE, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
    assertEquals(numOfTasks, response.getErrorTaskIdsCount());
    assertFalse(response.getStatus());

    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.SUCCEEDED.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.SUCCEEDED.name(),
        Integer.MAX_VALUE).isEmpty());

  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheSucceededTaskUpdateWithMismatchCommand(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    List<TaskUpdateEntry> mismatchedTaskUpdateEntries = new ArrayList<>();

    // Persist EXECUTING tasks
    // and also setup mismatched task update entries (different command IDs and jobworker IDs)
    // to trigger exceptions
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry
                        .getBatchReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry
                        .getIncrementalReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }


    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.SUCCEEDED, mismatchedTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    BucketReplicationTaskUpdateResponse response = omResponse.getBucketReplicationTaskUpdateResponse();
    assertNotNull(response);
    assertFalse(omResponse.getSuccess());
    assertEquals(Status.PARTIAL_TASK_UPDATE, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
    assertEquals(numOfTasks, response.getErrorTaskIdsCount());
    assertFalse(response.getStatus());

    // Check that all the executing commands still exist since they have not been removed
    for (OmBucketReplicationTaskKey executingTaskKey: executingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertTrue(omMetadataManager.getBatchReplicationTaskTable().isExist(executingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertTrue(omMetadataManager.getIncrementalReplicationTaskTable().isExist(executingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.SUCCEEDED.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.SUCCEEDED.name(),
        Integer.MAX_VALUE).isEmpty());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheFailedTaskUpdate(BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    // Persist EXECUTING tasks
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.FAILED, taskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());

    verifyTaskUpdates(bucketReplicationStage, bucketReplicationId, TaskStatus.FAILED.name(),
        taskUpdateEntries);

    // Check that all the executing commands do not exist since they have been moved to FAILED
    for (OmBucketReplicationTaskKey executingTaskKey: executingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertFalse(omMetadataManager.getBatchReplicationTaskTable().isExist(executingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertFalse(omMetadataManager.getIncrementalReplicationTaskTable().isExist(executingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheFailedTaskUpdateWithMismatchCommand(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    List<TaskUpdateEntry> mismatchedTaskUpdateEntries = new ArrayList<>();

    // Persist EXECUTING tasks
    // and also setup mismatched task update entries (different command IDs and jobworker IDs)
    // to trigger exceptions
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry
                        .getBatchReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry
                        .getIncrementalReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.FAILED, mismatchedTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    BucketReplicationTaskUpdateResponse response = omResponse.getBucketReplicationTaskUpdateResponse();
    assertNotNull(response);
    assertFalse(omResponse.getSuccess());
    assertEquals(Status.PARTIAL_TASK_UPDATE, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
    assertEquals(numOfTasks, response.getErrorTaskIdsCount());
    assertFalse(response.getStatus());

    // Check that all the executing commands still exist since they have not been moved to FAILED
    for (OmBucketReplicationTaskKey executingTaskKey: executingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertTrue(omMetadataManager.getBatchReplicationTaskTable().isExist(executingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertTrue(omMetadataManager.getIncrementalReplicationTaskTable().isExist(executingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheRetryTaskUpdate(BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    // Persist EXECUTING tasks
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    // Increment the retryTime for each taskUpdateEntries

    List<TaskUpdateEntry> retryTaskUpdateEntries = new ArrayList<>();
    final int numOfRetryKeysOrDiffs = 5;
    for (int i = 0; i < executingTaskKeys.size(); i++) {
      TaskUpdateEntry taskUpdateEntry = taskUpdateEntries.get(i);
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        List<String> retryKeys = generateRetryKeys(String.valueOf(i), numOfRetryKeysOrDiffs);
        retryTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry.getBatchReplicationTask().toBuilder()
                        .setRetryTimes(1)
                        .addAllRetryKeys(retryKeys)
                        .build()
                ).build()
        );
        break;
      case INCREMENTAL_REPLICATION:
        List<DiffReportEntryProto> retryDiffs = generateRetryDiffs(numOfRetryKeysOrDiffs);
        retryTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry.getIncrementalReplicationTask().toBuilder()
                        .setRetryTimes(1)
                        .addAllRetryDiffs(retryDiffs)
                        .build()
                ).build()
        );
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.RETRY, retryTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());

    // We check the PENDING commands since retry will requeue it to the PENDING
    verifyTaskUpdates(bucketReplicationStage, bucketReplicationId, TaskStatus.PENDING.name(),
        retryTaskUpdateEntries);

    // Check that all the executing commands do not exist since they have been moved to PENDING
    for (OmBucketReplicationTaskKey executingTaskKey: executingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertFalse(omMetadataManager.getBatchReplicationTaskTable().isExist(executingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertFalse(omMetadataManager.getIncrementalReplicationTaskTable().isExist(executingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    assertTrue(omMetadataManager.listBatchReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
    assertTrue(omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, TaskStatus.EXECUTING.name(),
        Integer.MAX_VALUE).isEmpty());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheRetryTaskUpdateWithMismatchCommand(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    List<TaskUpdateEntry> mismatchedTaskUpdateEntries = new ArrayList<>();

    // Persist EXECUTING tasks
    // and also setup mismatched task update entries (different command IDs and jobworker IDs)
    // to trigger exceptions
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry
                        .getBatchReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .setRetryTimes(1)
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry
                        .getIncrementalReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .setRetryTimes(1)
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.RETRY, mismatchedTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    BucketReplicationTaskUpdateResponse response = omResponse.getBucketReplicationTaskUpdateResponse();
    assertNotNull(response);
    assertFalse(omResponse.getSuccess());
    assertEquals(Status.PARTIAL_TASK_UPDATE, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
    assertEquals(numOfTasks, response.getErrorTaskIdsCount());
    assertFalse(response.getStatus());

    // Check that all the executing commands still exist since they have not been moved to PENDING
    for (OmBucketReplicationTaskKey executingTaskKey: executingTaskKeys) {
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        assertTrue(omMetadataManager.getBatchReplicationTaskTable().isExist(executingTaskKey));
        break;
      case INCREMENTAL_REPLICATION:
        assertTrue(omMetadataManager.getIncrementalReplicationTaskTable().isExist(executingTaskKey));
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheJWCommandExecutingTaskUpdate(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    // Persist EXECUTING tasks
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    // Update the modification time
    List<TaskUpdateEntry> jwExecutingTaskUpdateEntries = new ArrayList<>();
    for (int i = 0; i < executingTaskKeys.size(); i++) {
      TaskUpdateEntry taskUpdateEntry = taskUpdateEntries.get(i);
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        jwExecutingTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry.getBatchReplicationTask().toBuilder()
                        .setModificationTime(Time.now() + 10000).build())
                .build()
        );
        break;
      case INCREMENTAL_REPLICATION:
        jwExecutingTaskUpdateEntries.add(
            taskUpdateEntry.toBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry.getIncrementalReplicationTask().toBuilder()
                        .setModificationTime(Time.now() + 10000).build()
                ).build()
        );
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.JW_COMMAND_EXECUTING, jwExecutingTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());

    // Check that all the executing commands still exist and with modificationTime increased
    for (int i = 0; i < executingTaskKeys.size(); i++) {
      OmBucketReplicationTaskKey executingTaskKey = executingTaskKeys.get(i);
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        OmBatchReplicationTask batchReplicationTask =
            omMetadataManager.getBatchReplicationTaskTable().get(executingTaskKey);
        assertNotNull(batchReplicationTask);
        assertEquals(jwExecutingTaskUpdateEntries.get(i).getBatchReplicationTask().getModificationTime(),
            batchReplicationTask.getModificationTime());
        assertTrue(batchReplicationTask.getModificationTime() >
            taskUpdateEntries.get(i).getBatchReplicationTask().getModificationTime());
        break;
      case INCREMENTAL_REPLICATION:
        OmIncrementalReplicationTask incrementalReplicationTask =
            omMetadataManager.getIncrementalReplicationTaskTable().get(executingTaskKey);
        assertNotNull(incrementalReplicationTask);
        assertEquals(jwExecutingTaskUpdateEntries.get(i).getIncrementalReplicationTask().getModificationTime(),
            incrementalReplicationTask.getModificationTime());
        assertTrue(incrementalReplicationTask.getModificationTime() >
            taskUpdateEntries.get(i).getIncrementalReplicationTask().getModificationTime());
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheJwCommandExecutingTaskUpdateWithMismatchCommand(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    final int numOfTasks = 5;

    List<TaskUpdateEntry> taskUpdateEntries =
        getTaskUpdateEntries(bucketReplicationStage, numOfTasks);

    List<OmBucketReplicationTaskKey> executingTaskKeys = new ArrayList<>();
    List<TaskUpdateEntry> mismatchedTaskUpdateEntries = new ArrayList<>();

    // Persist EXECUTING tasks
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(bucketReplicationTaskKey, omBatchReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setBatchReplicationTask(
                    taskUpdateEntry
                        .getBatchReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .setModificationTime(Time.now())
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey bucketReplicationTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, TaskStatus.EXECUTING.name(),
                omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(bucketReplicationTaskKey,
            omIncrementalReplicationTask);
        executingTaskKeys.add(bucketReplicationTaskKey);

        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        TaskUpdateEntry mismatchedTaskUpdateEntry =
            TaskUpdateEntry.newBuilder()
                .setIncrementalReplicationTask(
                    taskUpdateEntry
                        .getIncrementalReplicationTask()
                        .toBuilder()
                        .setCommandId(HddsIdFactory.getLongId())
                        .setJobworkerId(jobworkerUuid)
                        .setModificationTime(Time.now())
                        .build())
                .build();
        mismatchedTaskUpdateEntries.add(mismatchedTaskUpdateEntry);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.JW_COMMAND_EXECUTING, mismatchedTaskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    BucketReplicationTaskUpdateResponse response = omResponse.getBucketReplicationTaskUpdateResponse();
    assertNotNull(response);
    assertFalse(omResponse.getSuccess());
    assertEquals(Status.PARTIAL_TASK_UPDATE, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
    assertEquals(numOfTasks, response.getErrorTaskIdsCount());
    assertFalse(response.getStatus());

    // Check that all the executing commands still exist and with modificationTime unchanged
    for (int i = 0; i < executingTaskKeys.size(); i++) {
      OmBucketReplicationTaskKey executingTaskKey = executingTaskKeys.get(i);
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        OmBatchReplicationTask batchReplicationTask =
            omMetadataManager.getBatchReplicationTaskTable().get(executingTaskKey);
        assertNotNull(batchReplicationTask);
        assertEquals(taskUpdateEntries.get(i).getBatchReplicationTask().getModificationTime(),
            batchReplicationTask.getModificationTime());
        break;
      case INCREMENTAL_REPLICATION:
        OmIncrementalReplicationTask incrementalReplicationTask =
            omMetadataManager.getIncrementalReplicationTaskTable().get(executingTaskKey);
        assertNotNull(incrementalReplicationTask);
        assertEquals(taskUpdateEntries.get(i).getIncrementalReplicationTask().getModificationTime(),
            incrementalReplicationTask.getModificationTime());
        break;
      case LIVE_REPLICATION:
      default:
        fail("Unsupported replication stage " + bucketReplicationStage);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testValidateAndUpdateCacheBucketReplicationNotExist(BucketReplicationStage bucketReplicationStage)
      throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    String bucketReplicationId = UUID.randomUUID().toString();
    final int numOfPendingTasks = 5;
    List<TaskUpdateEntry> taskUpdateEntries = getTaskUpdateEntries(bucketReplicationStage,
        numOfPendingTasks);

    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        bucketReplicationStage.toProto(), TaskUpdateType.PENDING, taskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_NOT_FOUND, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
  }

  @Test
  void testValidateAndUpdateCacheReplicationStageMismatch() throws Exception {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName("source-volume-" + UUID.randomUUID())
        .setBucketName("source-bucket-" + UUID.randomUUID())
        .setTargetServiceId("targetServiceId")
        .setTargetVolumeName("target-volume-" + UUID.randomUUID())
        .setTargetBucketName("target-bucket-" + UUID.randomUUID()).build();
    long creationTime = Time.now();
    String bucketReplicationId = UUID.randomUUID().toString();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(ozoneManager.getObjectIdFromTxId(1L))
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));


    final int numOfPendingTasks = 5;
    List<TaskUpdateEntry> taskUpdateEntries = getTaskUpdateEntries(BucketReplicationStage.INCREMENTAL_REPLICATION,
        numOfPendingTasks);

    // Set stage to INCREMENTAL_REPLICATION although the current bucket replication info is BATCH_REPLICATION
    OMRequest modifiedRequest = doPreExecute(bucketReplicationArgs, bucketReplicationId,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION, TaskUpdateType.PENDING, taskUpdateEntries);
    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationTaskUpdateRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getBucketReplicationTaskUpdateResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_STAGE_MISMATCH, omResponse.getStatus());
    assertEquals(Type.BucketReplicationTaskUpdate, omResponse.getCmdType());
  }

  private List<TaskUpdateEntry> getTaskUpdateEntries(BucketReplicationStage bucketReplicationStage,
      int numOfTasks) {
    long now = Time.now();
    List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (int i = 0; i < numOfTasks; i++) {
        TaskUpdateEntry.Builder builder = TaskUpdateEntry.newBuilder();
        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        BatchReplicationTask batchReplicationTask = BatchReplicationTask.newBuilder()
            .setTaskId(HddsIdFactory.getLongId())
            .setCommandId(HddsIdFactory.getLongId())
            .setJobworkerId(jobworkerUuid)
            .setStartKey(String.valueOf(i))
            .setNumOfEntries(ENTRIES_PER_COMMAND)
            .setRetryTimes(0)
            .setModificationTime(now)
            .build();
        taskUpdateEntries.add(builder
            .setBatchReplicationTask(batchReplicationTask).build());
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (int i = 0; i < numOfTasks; i++) {
        TaskUpdateEntry.Builder builder = TaskUpdateEntry.newBuilder();
        UUID jobworkerId = UUID.randomUUID();
        HddsProtos.UUID jobworkerUuid = HddsProtos.UUID.newBuilder()
            .setMostSigBits(jobworkerId.getMostSignificantBits())
            .setLeastSigBits(jobworkerId.getLeastSignificantBits())
            .build();
        IncrementalReplicationTask incrementalReplicationTask = IncrementalReplicationTask.newBuilder()
            .setTaskId(HddsIdFactory.getLongId())
            .setCommandId(HddsIdFactory.getLongId())
            .setJobworkerId(jobworkerUuid)
            .setDiffToken(String.valueOf(i))
            .setNumOfEntries(ENTRIES_PER_COMMAND)
            .setRetryTimes(0)
            .setModificationTime(now)
            .build();
        taskUpdateEntries.add(builder
            .setIncrementalReplicationTask(incrementalReplicationTask).build());
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }
    return taskUpdateEntries;
  }

  private void verifyTaskUpdates(BucketReplicationStage bucketReplicationStage,
      String bucketReplicationId, String status, List<TaskUpdateEntry> sentTasks)
      throws Exception {
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      List<OmBatchReplicationTask> batchReplicationTasks =
          omMetadataManager.listBatchReplicationTasks(bucketReplicationId, status,
              Integer.MAX_VALUE);
      assertEquals(sentTasks.size(), batchReplicationTasks.size());
      batchReplicationTasks.sort(Comparator.comparingLong(OmBatchReplicationTask::getTaskId));
      for (int i = 0; i < sentTasks.size(); i++) {
        BatchReplicationTask sentTask = sentTasks.get(i).getBatchReplicationTask();
        OmBatchReplicationTask persistedTask = batchReplicationTasks.get(i);
        assertEquals(OmBatchReplicationTask.getFromProtobuf(sentTask), persistedTask);
      }
      break;
    case INCREMENTAL_REPLICATION:
      List<OmIncrementalReplicationTask> incrementalReplicationTasks =
          omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId, status,
              Integer.MAX_VALUE);
      assertEquals(sentTasks.size(), incrementalReplicationTasks.size());
      incrementalReplicationTasks.sort(Comparator.comparingLong(OmIncrementalReplicationTask::getTaskId));
      for (int i = 0; i < sentTasks.size(); i++) {
        IncrementalReplicationTask sentTask = sentTasks.get(i).getIncrementalReplicationTask();
        OmIncrementalReplicationTask persistedTask = incrementalReplicationTasks.get(i);
        assertEquals(OmIncrementalReplicationTask.getFromProtobuf(sentTask), persistedTask);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }
  }

  private OMRequest doPreExecute(BucketReplicationArgs bucketReplicationArgs, String bucketReplicationId,
      BucketReplicationStageProto bucketReplicationStageProto, TaskUpdateType taskUpdateType,
      List<TaskUpdateEntry> taskUpdateEntries) throws Exception {
    OMRequest originalRequest = createBucketReplicationTaskUpdateRequest(
        bucketReplicationArgs, bucketReplicationId, bucketReplicationStageProto, taskUpdateType, taskUpdateEntries);

    OMBucketReplicationTaskUpdateRequest omBucketReplicationTaskUpdateRequest =
        new OMBucketReplicationTaskUpdateRequest(originalRequest);

    OMRequest modifiedRequest =
        omBucketReplicationTaskUpdateRequest.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  private OMRequest createBucketReplicationTaskUpdateRequest(
      BucketReplicationArgs bucketReplicationArgs, String bucketReplicationId,
      BucketReplicationStageProto bucketReplicationStageProto, TaskUpdateType taskUpdateType,
      List<TaskUpdateEntry> taskUpdateEntries) {

    ReplicationTaskUpdateArgs replicationTaskUpdateArgs = ReplicationTaskUpdateArgs.newBuilder()
        .setBucketReplicationArgs(bucketReplicationArgs)
        .setBucketReplicationId(bucketReplicationId)
        .setReplicationStage(bucketReplicationStageProto)
        .setTaskUpdateType(taskUpdateType)
        .addAllTaskUpdateEntries(taskUpdateEntries)
        .build();

    return OMRequest.newBuilder().setBucketReplicationTaskUpdateRequest(
        BucketReplicationTaskUpdateRequest.newBuilder().setTaskUpdateArgs(replicationTaskUpdateArgs))
        .setCmdType(OzoneManagerProtocolProtos.Type.BucketReplicationTaskUpdate)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {
    ReplicationTaskUpdateArgs original = originalRequest.getBucketReplicationTaskUpdateRequest()
        .getTaskUpdateArgs();
    ReplicationTaskUpdateArgs updated = modifiedRequest.getBucketReplicationTaskUpdateRequest()
        .getTaskUpdateArgs();

    assertEquals(original.getBucketReplicationArgs().getVolumeName(),
        updated.getBucketReplicationArgs().getVolumeName());
    assertEquals(original.getBucketReplicationArgs().getBucketName(),
        updated.getBucketReplicationArgs().getBucketName());
    assertEquals(original.getBucketReplicationArgs().getTargetServiceId(),
        updated.getBucketReplicationArgs().getTargetServiceId());
    assertEquals(original.getBucketReplicationArgs().getTargetVolumeName(),
        updated.getBucketReplicationArgs().getTargetVolumeName());
    assertEquals(original.getBucketReplicationArgs().getTargetBucketName(),
        updated.getBucketReplicationArgs().getTargetBucketName());

    assertEquals(original.getBucketReplicationId(), updated.getBucketReplicationId());
    assertEquals(BucketReplicationStage.fromProto(original.getReplicationStage()),
        BucketReplicationStage.fromProto(updated.getReplicationStage()));
    assertEquals(original.getTaskUpdateType(), updated.getTaskUpdateType());
    assertEquals(original.getTaskUpdateEntriesList(), updated.getTaskUpdateEntriesList());
  }

  private List<String> generateRetryKeys(String startKey, int numOfEntries) {
    List<String> res = new ArrayList<>();
    for (int i = 1; i <= numOfEntries; i++) {
      res.add(startKey + i);
    }
    return res;
  }

  private List<DiffReportEntryProto> generateRetryDiffs(int numOfEntries) {
    List<DiffReportEntryProto> res = new ArrayList<>();
    String prefix = RandomStringUtils.secure().nextAlphanumeric(5);
    for (int i = 0; i < numOfEntries; i++) {
      res.add(DiffReportEntryProto
          .newBuilder()
          .setDiffType(DiffTypeProto.CREATE)
          .setSourcePath(prefix + i)
          .build()
      );
    }
    return res;
  }
}
