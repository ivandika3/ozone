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

import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_REPLICATION_LOCK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PARTIAL_TASK_UPDATE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.sync.OMBucketReplicationTaskUpdateResponse;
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
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles bucket replication task update request.
 */
public class OMBucketReplicationTaskUpdateRequest extends OMClientRequest {
  private static final Logger LOG =
      LoggerFactory.getLogger(OMBucketReplicationTaskUpdateRequest.class);

  public OMBucketReplicationTaskUpdateRequest(OMRequest omRequest) {
    super(omRequest);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    BucketReplicationTaskUpdateRequest request =
        super.preExecute(ozoneManager).getBucketReplicationTaskUpdateRequest();

    ReplicationTaskUpdateArgs replicationTaskUpdateArgs = request.getTaskUpdateArgs();

    BucketReplicationStage replicationStage = BucketReplicationStage.fromProto(
        replicationTaskUpdateArgs.getReplicationStage());
    List<TaskUpdateEntry> taskUpdateEntries = replicationTaskUpdateArgs.getTaskUpdateEntriesList();
    switch (replicationStage) {
    case BATCH_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        if (!taskUpdateEntry.hasBatchReplicationTask()) {
          throw new OMException("Task update entry " + taskUpdateEntry +
              "does not contain batch replication task",
              ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
        }
        if (taskUpdateEntry.hasIncrementalReplicationTask()) {
          throw new OMException("Task update entry " + taskUpdateEntry +
              "for batch replication task contains incremental replication task instead",
              ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
        }
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        if (!taskUpdateEntry.hasIncrementalReplicationTask()) {
          throw new OMException("Task update entry " + taskUpdateEntry +
              "does not contain incremental replication task",
              ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
        }
        if (taskUpdateEntry.hasBatchReplicationTask()) {
          throw new OMException("Task update entry " + taskUpdateEntry +
              "for incremental replication task contains batch replication task instead",
              ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
        }
      }
      break;
    default:
      throw new OMException("Unsupported replication stage " + replicationStage,
          ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
    }

    TaskUpdateType taskUpdateType = replicationTaskUpdateArgs.getTaskUpdateType();
    switch (taskUpdateType) {
    case EXECUTING:
    case PENDING:
    case SUCCEEDED:
    case FAILED:
    case RETRY:
    case JW_COMMAND_EXECUTING:
      break;
    default:
      throw new OMException("Unrecognized task update type " + taskUpdateType,
          ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
    }

    // The ACL check can be moved of preExecute since it does not need to read from OM DB
    if (ozoneManager.getAclsEnabled()) {
      UserGroupInformation ugi = createUGIForApi();
      if (!ozoneManager.isAdmin(ugi)) {
        throw new OMException("Access denied for user " + ugi + ". "
            + "Only admin is allowed to setting bucket replication status.",
            OMException.ResultCodes.ACCESS_DENIED);
      }
    }

    return getOmRequest().toBuilder().setBucketReplicationTaskUpdateRequest(request)
        .setUserInfo(getUserInfo()).build();
  }

  @Override
  @SuppressWarnings("checkstyle:MethodLength")
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long transactionLogIndex = context.getIndex();
    OMMetrics omMetrics = ozoneManager.getMetrics();
    // TODO(BR): Separate the metrics based on the replication stage and update type
    omMetrics.incNumBucketReplicationTaskUpdate();

    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();

    BucketReplicationTaskUpdateRequest replicationTaskUpdateRequest = getOmRequest()
        .getBucketReplicationTaskUpdateRequest();
    ReplicationTaskUpdateArgs replicationTaskUpdateArgs =
        replicationTaskUpdateRequest.getTaskUpdateArgs();
    String bucketReplicationId = replicationTaskUpdateArgs.getBucketReplicationId();
    BucketReplicationStage bucketReplicationStage =
        BucketReplicationStage.fromProto(replicationTaskUpdateArgs.getReplicationStage());
    BucketReplicationArgs bucketReplicationArgs =
        replicationTaskUpdateArgs.getBucketReplicationArgs();
    TaskUpdateType taskUpdateType = replicationTaskUpdateArgs.getTaskUpdateType();

    OMResponse.Builder omResponse = OmResponseUtil.getOMResponseBuilder(getOmRequest());

    AuditLogger auditLogger = ozoneManager.getAuditLogger();
    Map<String, String> auditMap = new HashMap<>();
    auditMap.put("BucketReplicationId", bucketReplicationId);
    auditMap.put("BucketReplicationStage", bucketReplicationStage.toString());
    auditMap.put("TaskUpdateType", String.valueOf(taskUpdateType));

    OzoneManagerProtocolProtos.UserInfo userInfo = getOmRequest().getUserInfo();
    Exception exception = null;
    boolean acquiredLock = false;

    OMClientResponse omClientResponse = null;
    Result result = null;

    List<OmBucketReplicationTaskKey> deletedTaskKeys = new ArrayList<>();
    List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>>
        batchReplicationTasks = new ArrayList<>();
    List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>>
        incrementalReplicationTasks = new ArrayList<>();
    List<OmBucketReplicationTaskKey> failedTaskUpdateKeys = new ArrayList<>();
    List<TaskUpdateEntry> taskUpdateEntries = replicationTaskUpdateArgs.getTaskUpdateEntriesList();

    try {
      // acquire lock
      mergeOmLockDetails(metadataManager.getLock().acquireWriteLock(
          BUCKET_REPLICATION_LOCK, bucketReplicationId));
      acquiredLock = getOmLockDetails().isLockAcquired();

      String bucketReplicationKey = metadataManager.getBucketReplicationKey(
          bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
          bucketReplicationArgs.getTargetServiceId(), bucketReplicationArgs.getTargetVolumeName(),
          bucketReplicationArgs.getTargetBucketName());
      OmBucketReplicationInfo omBucketReplicationInfo =
          metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);

      if (omBucketReplicationInfo == null) {
        throw new OMException("Bucket replication does not exist", ResultCodes.BUCKET_REPLICATION_NOT_FOUND);
      }

      if (!omBucketReplicationInfo.getId().equals(bucketReplicationId)) {
        throw new OMException("Bucket replication ID mismatch", ResultCodes.BUCKET_REPLICATION_NOT_FOUND);
      }

      if (!omBucketReplicationInfo.getBucketReplicationStage().equals(bucketReplicationStage)) {
        throw new OMException("Bucket replication stage mismatch",
            ResultCodes.BUCKET_REPLICATION_STAGE_MISMATCH);
      }
      // TODO(BR): If we don't need read-after-write consistency, it might be ok to simply skip the cache
      // TODO(BR): We might need to add another SENT / DISPATCHED status (i.e. command that submitted but the
      //  JW has not acknowledged it). Or we can be even more granular by supporting SENDING / DISPATCHING
      //  to indicate that the command might / might not be sent successfully to the jobworkers.
      //  Additionally, we might want to have SUCCESSFUL commands, but currently omitted to reduce memory and disk
      //  overheads
      // We will check the command first (whether the task exists and whether the jobworker ID and command ID matches)
      // to ensure that duplicated / older commands are ignored.
      // Since a single task ID might correspond to more than one command IDs, we might need to add command ID
      // validation, i.e. only update the task status only if the command ID is correct
      // Possible case,
      //  1. OM sends a command ID 1 for task ID 1 to JW1
      //  2. JW1 is stuck for a long time
      //  3. OM thinks command as expired, and send another command with ID 2 (still for task ID 1) to JW2
      //  4. JW2 responds with command ID 2 result to OM, and OM update the task
      //  5. JW1 gets unstuck and responds with command ID 1 result to OM, and OM incorrect update the task
      // TODO(BR): We might need to use the PARTIAL_TASK_UPDATE for partial failures
      // TODO(BR): Deduplicate the implementation
      switch (taskUpdateType) {
      case PENDING:
        handlePendingTaskUpdates(bucketReplicationId, bucketReplicationStage, taskUpdateEntries,
            batchReplicationTasks, incrementalReplicationTasks, metadataManager, transactionLogIndex);
        break;
      case EXECUTING:
        handleExecutingTaskUpdates(bucketReplicationId, bucketReplicationStage, taskUpdateEntries,
            batchReplicationTasks, incrementalReplicationTasks, failedTaskUpdateKeys, deletedTaskKeys,
            metadataManager, transactionLogIndex);
        break;
      case SUCCEEDED:
        handleSucceededTaskUpdates(bucketReplicationId, bucketReplicationStage, taskUpdateEntries,
            failedTaskUpdateKeys, deletedTaskKeys, metadataManager, transactionLogIndex);
        break;
      case RETRY:
        handleRetryTaskUpdates(bucketReplicationId, bucketReplicationStage, taskUpdateEntries, batchReplicationTasks,
            incrementalReplicationTasks, failedTaskUpdateKeys, deletedTaskKeys, metadataManager, transactionLogIndex);
        break;
      case FAILED:
        handleFailedTaskUpdates(bucketReplicationId, bucketReplicationStage, taskUpdateEntries, batchReplicationTasks,
            incrementalReplicationTasks, failedTaskUpdateKeys, deletedTaskKeys, metadataManager, transactionLogIndex);
        break;
      case JW_COMMAND_EXECUTING:
        handleJWCommandExecutingTaskUpdates(bucketReplicationId, bucketReplicationStage,
            taskUpdateEntries, batchReplicationTasks, incrementalReplicationTasks, failedTaskUpdateKeys,
            metadataManager, transactionLogIndex);
        break;
      default:
        throw new OMException("Unrecognized task update type " + taskUpdateType,
            ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
      }

      boolean updateStatus = failedTaskUpdateKeys.isEmpty();
      omResponse.setBucketReplicationTaskUpdateResponse(
          BucketReplicationTaskUpdateResponse.newBuilder()
          .addAllErrorTaskIds(failedTaskUpdateKeys.stream().map(
              OmBucketReplicationTaskKey::getTaskId).collect(Collectors.toList()))
          .setStatus(updateStatus))
          .setStatus(updateStatus ? OK : PARTIAL_TASK_UPDATE)
          .setSuccess(updateStatus)
          .build();
      omClientResponse = new OMBucketReplicationTaskUpdateResponse(
          omResponse.build(), bucketReplicationStage, bucketReplicationId,
          deletedTaskKeys, batchReplicationTasks, incrementalReplicationTasks);
      result = Result.SUCCESS;
    } catch (IOException ex) {
      exception = ex;
      omClientResponse = new OMBucketReplicationTaskUpdateResponse(
          createErrorOMResponse(omResponse, exception));
      result = Result.FAILURE;
    } finally {
      if (acquiredLock) {
        mergeOmLockDetails(metadataManager.getLock().releaseWriteLock(BUCKET_REPLICATION_LOCK, bucketReplicationId));
      }
      if (omClientResponse != null) {
        omClientResponse.setOmLockDetails(getOmLockDetails());
      }
    }

    // Performing audit logging outside of the lock
    auditTasks(auditMap, bucketReplicationStage, deletedTaskKeys,
        batchReplicationTasks, incrementalReplicationTasks, failedTaskUpdateKeys);
    markForAudit(auditLogger, buildAuditMessage(OMAction.UPDATE_BUCKET_REPLICATION_TASK,
        auditMap, exception, userInfo));

    switch (result) {
    case SUCCESS:
      if (LOG.isDebugEnabled()) {
        LOG.debug("Bucket replication tasks update success. BucketReplicationId:{}, " +
            "ReplicationStage:{}, TaskUpdateType:{}",
            bucketReplicationId, bucketReplicationStage, taskUpdateType);
      }
      break;
    case FAILURE:
      omMetrics.incNumBucketReplicationTaskUpdateFails();
      if (LOG.isDebugEnabled()) {
        LOG.debug("Bucket replication tasks update failed. BucketReplicationId:{}, " +
            "ReplicationStage:{}, TaskUpdateType:{}, FailedTaskKeys:{}",
            bucketReplicationId, bucketReplicationArgs, taskUpdateType, failedTaskUpdateKeys);
      }
      break;
    default:
      LOG.error("Unrecognized Result for {}: {}", OMBucketReplicationTaskUpdateResponse.class.getSimpleName(),
          replicationTaskUpdateRequest);
    }
    return omClientResponse;
  }

  private void handlePendingTaskUpdates(String bucketReplicationId, BucketReplicationStage bucketReplicationStage,
      List<TaskUpdateEntry> taskUpdateEntries,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks,
      OMMetadataManager metadataManager, long transactionLogIndex) {
    // Add to PENDING tasks
    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        BatchReplicationTask batchReplicationTask = taskUpdateEntry.getBatchReplicationTask();
        OmBucketReplicationTaskKey pendingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.PENDING.name(), batchReplicationTask.getTaskId());
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(batchReplicationTask);
        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(pendingTaskKey),
            CacheValue.get(transactionLogIndex, omBatchReplicationTask)
        );
        batchReplicationTasks.add(Pair.of(pendingTaskKey, omBatchReplicationTask));
      }
    } else if (bucketReplicationStage.equals(BucketReplicationStage.INCREMENTAL_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        IncrementalReplicationTask incrementalReplicationTask =
            taskUpdateEntry.getIncrementalReplicationTask();
        OmBucketReplicationTaskKey pendingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.PENDING.name(), incrementalReplicationTask.getTaskId());
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(incrementalReplicationTask);
        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(pendingTaskKey),
            CacheValue.get(transactionLogIndex, omIncrementalReplicationTask)
        );
        incrementalReplicationTasks.add(Pair.of(pendingTaskKey, omIncrementalReplicationTask));
      }
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void handleExecutingTaskUpdates(String bucketReplicationId, BucketReplicationStage bucketReplicationStage,
      List<TaskUpdateEntry> taskUpdateEntries,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks,
      List<OmBucketReplicationTaskKey> failedTaskUpdateKeys, List<OmBucketReplicationTaskKey> deletedTaskKeys,
      OMMetadataManager metadataManager, long transactionLogIndex) throws IOException {
    // Remove from PENDING tasks, add to EXECUTING tasks
    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey pendingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.PENDING.name(), omBatchReplicationTask.getTaskId());

        if (!metadataManager.getBatchReplicationTaskTable().isExist(pendingTaskKey)) {
          LOG.warn("There are no pending task for batch replication task {}",
              omBatchReplicationTask);
          failedTaskUpdateKeys.add(pendingTaskKey);
          continue;
        }

        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omBatchReplicationTask.getTaskId());

        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(pendingTaskKey),
            CacheValue.get(transactionLogIndex));
        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex, omBatchReplicationTask)
        );
        deletedTaskKeys.add(pendingTaskKey);
        batchReplicationTasks.add(Pair.of(executingTaskKey, omBatchReplicationTask));
      }
    } else if (bucketReplicationStage.equals(BucketReplicationStage.INCREMENTAL_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey pendingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.PENDING.name(), omIncrementalReplicationTask.getTaskId());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omIncrementalReplicationTask.getTaskId());

        if (!metadataManager.getIncrementalReplicationTaskTable().isExist(pendingTaskKey)) {
          LOG.warn("There are no pending task for incremental replication task {}",
              omIncrementalReplicationTask);
          failedTaskUpdateKeys.add(pendingTaskKey);
          continue;
        }

        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(pendingTaskKey),
            CacheValue.get(transactionLogIndex));
        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex, omIncrementalReplicationTask)
        );
        deletedTaskKeys.add(pendingTaskKey);
        incrementalReplicationTasks.add(Pair.of(executingTaskKey, omIncrementalReplicationTask));
      }
    }

  }

  private void handleSucceededTaskUpdates(String bucketReplicationId, BucketReplicationStage bucketReplicationStage,
      List<TaskUpdateEntry> taskUpdateEntries,
      List<OmBucketReplicationTaskKey> failedTaskUpdateKeys, List<OmBucketReplicationTaskKey> deletedTaskKeys,
      OMMetadataManager metadataManager, long transactionLogIndex) throws IOException {
    // Remove from EXECUTING tasks
    // TODO(BR): Instead of simply removing the tasks, we can instead add this to the SUCCEEDED tasks
    //  so that in case of restart, we can skip the succeeded task's and only retry pending / executing /
    //  failed tasks.
    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omBatchReplicationTask.getTaskId());

        OmBatchReplicationTask previousExecutingTask =
            metadataManager.getBatchReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for batch replication task {}",
              omBatchReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }


        if (isCommandMismatched(previousExecutingTask, omBatchReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex));
        deletedTaskKeys.add(executingTaskKey);
      }
    } else if (bucketReplicationStage.equals(BucketReplicationStage.INCREMENTAL_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omIncrementalReplicationTask.getTaskId());

        OmIncrementalReplicationTask previousExecutingTask =
            metadataManager.getIncrementalReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for incremental replication task {}",
              omIncrementalReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omIncrementalReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex));
        deletedTaskKeys.add(executingTaskKey);
      }
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void handleRetryTaskUpdates(String bucketReplicationId, BucketReplicationStage bucketReplicationStage,
      List<TaskUpdateEntry> taskUpdateEntries,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks,
      List<OmBucketReplicationTaskKey> failedTaskUpdateKeys, List<OmBucketReplicationTaskKey> deletedTaskKeys,
      OMMetadataManager metadataManager, long transactionLogIndex) throws IOException {
    // Remove from EXECUTING, add to PENDING
    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omBatchReplicationTask.getTaskId());
        OmBucketReplicationTaskKey pendingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.PENDING.name(), omBatchReplicationTask.getTaskId());

        OmBatchReplicationTask previousExecutingTask =
            metadataManager.getBatchReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for batch replication task {}",
              omBatchReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omBatchReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex));
        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(pendingTaskKey),
            CacheValue.get(transactionLogIndex, omBatchReplicationTask)
        );
        deletedTaskKeys.add(executingTaskKey);
        batchReplicationTasks.add(Pair.of(pendingTaskKey, omBatchReplicationTask));
      }
    } else if (bucketReplicationStage.equals(BucketReplicationStage.INCREMENTAL_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omIncrementalReplicationTask.getTaskId());
        OmBucketReplicationTaskKey pendingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.PENDING.name(), omIncrementalReplicationTask.getTaskId());

        OmIncrementalReplicationTask previousExecutingTask =
            metadataManager.getIncrementalReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for incremental replication task {}",
              omIncrementalReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omIncrementalReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex));
        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(pendingTaskKey),
            CacheValue.get(transactionLogIndex, omIncrementalReplicationTask)
        );
        deletedTaskKeys.add(executingTaskKey);
        incrementalReplicationTasks.add(Pair.of(pendingTaskKey, omIncrementalReplicationTask));
      }
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void handleFailedTaskUpdates(String bucketReplicationId, BucketReplicationStage bucketReplicationStage,
      List<TaskUpdateEntry> taskUpdateEntries,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks,
      List<OmBucketReplicationTaskKey> failedTaskUpdateKeys, List<OmBucketReplicationTaskKey> deletedTaskKeys,
      OMMetadataManager metadataManager, long transactionLogIndex) throws IOException {
    // Remove from EXECUTING tasks add to FAILED tasks
    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omBatchReplicationTask.getTaskId());
        OmBucketReplicationTaskKey failedTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.FAILED.name(), omBatchReplicationTask.getTaskId());

        OmBatchReplicationTask previousExecutingTask =
            metadataManager.getBatchReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for batch replication task {}",
              omBatchReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omBatchReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex));
        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(failedTaskKey),
            CacheValue.get(transactionLogIndex, omBatchReplicationTask)
        );
        deletedTaskKeys.add(executingTaskKey);
        batchReplicationTasks.add(Pair.of(failedTaskKey, omBatchReplicationTask));
      }
    } else if (bucketReplicationStage.equals(BucketReplicationStage.INCREMENTAL_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omIncrementalReplicationTask.getTaskId());
        OmBucketReplicationTaskKey failedTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.FAILED.name(), omIncrementalReplicationTask.getTaskId());

        OmIncrementalReplicationTask previousExecutingTask =
            metadataManager.getIncrementalReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for incremental replication task {}",
              omIncrementalReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omIncrementalReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex));
        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(failedTaskKey),
            CacheValue.get(transactionLogIndex, omIncrementalReplicationTask)
        );
        deletedTaskKeys.add(executingTaskKey);
        incrementalReplicationTasks.add(Pair.of(failedTaskKey, omIncrementalReplicationTask));
      }
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void handleJWCommandExecutingTaskUpdates(String bucketReplicationId,
      BucketReplicationStage bucketReplicationStage,
      List<TaskUpdateEntry> taskUpdateEntries,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks,
      List<OmBucketReplicationTaskKey> failedTaskUpdateKeys,
      OMMetadataManager metadataManager, long transactionLogIndex) throws IOException {
    // Update the EXECUTING tasks (currently only modificationTime should be changed)
    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.getFromProtobuf(taskUpdateEntry.getBatchReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omBatchReplicationTask.getTaskId());

        OmBatchReplicationTask previousExecutingTask =
            metadataManager.getBatchReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for batch replication task {}",
              omBatchReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omBatchReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        // Just update the modificationTime
        omBatchReplicationTask = previousExecutingTask.toBuilder()
            .setModificationTime(omBatchReplicationTask.getModificationTime())
            .build();

        metadataManager.getBatchReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex, omBatchReplicationTask)
        );
        batchReplicationTasks.add(Pair.of(executingTaskKey, omBatchReplicationTask));
      }
    } else if (bucketReplicationStage.equals(BucketReplicationStage.INCREMENTAL_REPLICATION)) {
      for (TaskUpdateEntry taskUpdateEntry : taskUpdateEntries) {
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.getFromProtobuf(taskUpdateEntry.getIncrementalReplicationTask());
        OmBucketReplicationTaskKey executingTaskKey = new OmBucketReplicationTaskKey(bucketReplicationId,
            TaskStatus.EXECUTING.name(), omIncrementalReplicationTask.getTaskId());

        OmIncrementalReplicationTask previousExecutingTask =
            metadataManager.getIncrementalReplicationTaskTable().get(executingTaskKey);
        if (previousExecutingTask == null) {
          LOG.warn("There are no executing task for incremental replication task {}",
              omIncrementalReplicationTask);
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        if (isCommandMismatched(previousExecutingTask, omIncrementalReplicationTask)) {
          failedTaskUpdateKeys.add(executingTaskKey);
          continue;
        }

        // Just update the modificationTime
        omIncrementalReplicationTask = previousExecutingTask.toBuilder()
            .setModificationTime(omIncrementalReplicationTask.getModificationTime())
            .build();

        metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(
            new CacheKey<>(executingTaskKey),
            CacheValue.get(transactionLogIndex, omIncrementalReplicationTask)
        );
        incrementalReplicationTasks.add(Pair.of(executingTaskKey, omIncrementalReplicationTask));
      }
    }
  }

  private void auditTasks(Map<String, String> auditMap, BucketReplicationStage bucketReplicationStage,
      List<OmBucketReplicationTaskKey> deletedTaskKeys,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks,
      List<OmBucketReplicationTaskKey> failedUpdateTaskKeys) {
    List<String> deletedTaskIds = deletedTaskKeys.stream().map(OmBucketReplicationTaskKey::getTaskId)
        .map(String::valueOf).collect(Collectors.toList());
    auditMap.put("deletedTaskIds", String.join(",", deletedTaskIds));
    List<String> createdTaskIds = new ArrayList<>();
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      createdTaskIds = batchReplicationTasks.stream().map(Pair::getKey)
          .map(OmBucketReplicationTaskKey::getTaskId).map(String::valueOf)
          .collect(Collectors.toList());
      break;
    case INCREMENTAL_REPLICATION:
      createdTaskIds = incrementalReplicationTasks.stream().map(Pair::getKey)
          .map(OmBucketReplicationTaskKey::getTaskId).map(String::valueOf)
          .collect(Collectors.toList());
      break;
    default:
    }
    auditMap.put("createdTaskIds", String.join(",", createdTaskIds));
    List<String> failedUpdateTaskIds = failedUpdateTaskKeys.stream().map(OmBucketReplicationTaskKey::getTaskId)
        .map(String::valueOf).collect(Collectors.toList());
    auditMap.put("failedUpdatedTaskTaskIds", String.join(",", failedUpdateTaskIds));
  }

  private boolean isCommandMismatched(OmBatchReplicationTask previousTask, OmBatchReplicationTask newTask) {
    if ((previousTask.getCommandId() != 0 && newTask.getCommandId() != 0) &&
        previousTask.getCommandId() != newTask.getCommandId()) {
      LOG.warn("The previous task {} command ID {} and new task command ID {} is mismatched",
          previousTask.getTaskId(), previousTask.getCommandId(), newTask.getCommandId());
      return true;
    }

    if ((previousTask.getJobworkerId() != null && newTask.getJobworkerId() != null)
        && !previousTask.getJobworkerId().equals(newTask.getJobworkerId())) {
      LOG.warn("The previous task {} jobworker ID {} and new task jobworker ID {} is mismatched",
          previousTask.getTaskId(), previousTask.getJobworkerId(), newTask.getJobworkerId());
      return true;
    }

    return false;

  }

  private boolean isCommandMismatched(OmIncrementalReplicationTask previousTask,
      OmIncrementalReplicationTask newTask) {
    if ((previousTask.getCommandId() != 0 && newTask.getCommandId() != 0) &&
        previousTask.getCommandId() != newTask.getCommandId()) {
      LOG.warn("The previous task {} jobworker ID {} and new task jobworker ID {} is mismatched",
          previousTask.getTaskId(), previousTask.getCommandId(), newTask.getCommandId());
      return true;
    }

    if ((previousTask.getJobworkerId() != null && newTask.getJobworkerId() != null)
        && !previousTask.getJobworkerId().equals(newTask.getJobworkerId())) {
      LOG.warn("The previous task {} jobworker ID {} and new task jobworker ID {} is mismatched",
          previousTask.getTaskId(), previousTask.getJobworkerId(), newTask.getJobworkerId());
      return true;
    }

    return false;

  }
}
