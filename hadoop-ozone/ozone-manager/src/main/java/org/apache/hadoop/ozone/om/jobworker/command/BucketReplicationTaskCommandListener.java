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

package org.apache.hadoop.ozone.om.jobworker.command;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.protocol.JobworkerDetails;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BatchReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BucketReplicationTaskResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandExecutionResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandResultCode;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.InitialBatchReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.BucketReplicationStageProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.IncrementalReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.InitialBatchReplicationTaskCommand;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.sync.BucketReplicationConfiguration;
import org.apache.hadoop.ozone.om.sync.BucketReplicationManager;
import org.apache.hadoop.ozone.om.sync.BucketReplicationUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateType;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.ClientId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Command listener for bucket replication task commands.
 * <p>
 * Command dispatch state is kept only in the memory of the OM leader and every command is stamped with the term of
 * the leader that sent it. The listener only updates the persisted replication tasks if this OM is still the ready
 * leader of the term in which the command was sent. Commands dropped on a leadership change are therefore ignored
 * here, and the persisted task state remains the source of truth for re-issuing the work.
 * TODO(BR): Instead of sending a single command for each JW command response,
 *  we can instead batch the command and flush them after a period of time (similar
 *  SCM in SCMHATransactionBufferMonitorTask (HDDS-8508)). This might prevent issues
 *  where a lot of JW response is sent at the same time (e.g. target cluster failures).
 */
public class BucketReplicationTaskCommandListener implements JobworkerCommandListener {

  private static final Logger LOG = LoggerFactory.getLogger(BucketReplicationTaskCommandListener.class);

  private final OzoneManager ozoneManager;
  private final BucketReplicationManager bucketReplicationManager;
  private final int batchReplicationMaxRetryCount;
  private final int incrementalReplicationMaxRetryCount;

  // TODO(BR): We might want to make this unique per replication task
  private final ClientId clientId = ClientId.randomId();
  private final AtomicLong callId = new AtomicLong(0);

  public BucketReplicationTaskCommandListener(OzoneManager ozoneManager) {
    Objects.requireNonNull(ozoneManager);
    Objects.requireNonNull(ozoneManager.getBucketReplicationManager());
    this.ozoneManager = ozoneManager;
    this.bucketReplicationManager = this.ozoneManager.getBucketReplicationManager();
    BucketReplicationConfiguration bucketReplicationConfiguration = ozoneManager.getConfiguration()
        .getObject(BucketReplicationConfiguration.class);
    this.batchReplicationMaxRetryCount = bucketReplicationConfiguration.getBatchReplicationMaxRetryCount();
    this.incrementalReplicationMaxRetryCount = bucketReplicationConfiguration.getIncrementalReplicationMaxRetryCount();
  }

  @Override
  public void onSendCommand(OMJobworkerCommandProto command, UUID jobworkerUuid) {
  }

  @Override
  public void onCommandSucceeded(JobworkerCommandInfo statusInfo, CommandExecutionResultsProto executionResultsProto,
      JobworkerDetails jobworkerDetails) {
    if (!(statusInfo.getCommand() instanceof BucketReplicationTaskCommand)) {
      LOG.warn("Ignore the successful command {} as it is not a bucket replication task command",
          statusInfo.getCommandId());
      return;
    }
    // Forward this to the correct bucket replication coordinator based on the bucket replication ID
    final BucketReplicationTaskCommand bucketReplicationTaskCommand =
        (BucketReplicationTaskCommand) statusInfo.getCommand();
    final String bucketReplicationId = bucketReplicationTaskCommand.getReplicationId();
    final OmBucketReplicationArgs bucketReplicationArgs = bucketReplicationTaskCommand.toBucketReplicationArgs();

    try {
      if (!isLeaderReadyInCommandTerm(statusInfo)) {
        return;
      }

      OmBucketReplicationInfo bucketReplicationInfo = getBucketReplicationInfo(bucketReplicationArgs);
      if (bucketReplicationInfo == null) {
        LOG.warn("Encountered a success command for a bucket args {} that does not exist, ignoring it",
            bucketReplicationArgs);
        return;
      }

      // Assert that the bucket replication ID of the command is correct
      if (!bucketReplicationId.equals(bucketReplicationInfo.getId())) {
        LOG.warn("The BucketReplicationTaskCommand replication ID {} is not the same as " +
            "bucket replication ID {} for same parameters",
            bucketReplicationTaskCommand.getReplicationId(), bucketReplicationInfo.getId());
        return;
      }

      // This is just quick sanity check, since incremental replication stage can be run multiple times
      // the task update request will ensure that the old commands from old tasks will be ignored
      if (!bucketReplicationTaskCommand.getBucketReplicationStage().equals(
          bucketReplicationInfo.getBucketReplicationStage())) {
        LOG.warn("The BucketReplicationTaskCommand {} for stage {} is not the same as the current " +
                "bucket replication {} stage {}, do nothing", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getBucketReplicationStage(), bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStage());
        return;
      }

      // TODO(BR): Handle the bucket replication status (e.g. if the replication status is already FAILED)
      //  then we can ignore this command
      TaskUpdateEntry taskUpdateEntry = getTaskUpdateEntry(
          jobworkerDetails.getUuid(), bucketReplicationTaskCommand, TaskUpdateType.SUCCEEDED, null, null);

      BucketReplicationUtils.sendTaskUpdateRequest(
          ozoneManager, clientId, callId.incrementAndGet(),
          bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.SUCCEEDED,
          Collections.singletonList(taskUpdateEntry),
          getFailedResultCode(bucketReplicationTaskCommand.getBucketReplicationStage()));
    } catch (Exception e) {
      // TODO(BR): We might need to handle this better
      LOG.error("Bucket replication {} cannot handle command success", bucketReplicationId, e);
    }
  }

  @Override
  public void onCommandFailed(JobworkerCommandInfo statusInfo, CommandExecutionResultsProto executionResultsProto,
      JobworkerDetails jobworkerDetails) {
    if (!(statusInfo.getCommand() instanceof BucketReplicationTaskCommand)) {
      LOG.warn("Ignore the failed command {} as it is not a bucket replication task command",
          statusInfo.getCommandId());
      return;
    }

    LOG.warn("Bucket replication task command {} failed on Jobworker: {}, error code: {}, error message: {}",
        statusInfo.getCommandId(), jobworkerDetails.getUuidString(),
        statusInfo.getResultCode(), statusInfo.getMessage());
    final BucketReplicationTaskCommand bucketReplicationTaskCommand =
        (BucketReplicationTaskCommand) statusInfo.getCommand();
    final String bucketReplicationId = bucketReplicationTaskCommand.getReplicationId();
    final OmBucketReplicationArgs bucketReplicationArgs = bucketReplicationTaskCommand.toBucketReplicationArgs();
    try {
      if (!isLeaderReadyInCommandTerm(statusInfo)) {
        return;
      }

      OmBucketReplicationInfo bucketReplicationInfo = getBucketReplicationInfo(bucketReplicationArgs);
      if (bucketReplicationInfo == null) {
        LOG.warn("Encountered a failed command for a bucket args {} that does not exist, ignoring it",
            bucketReplicationArgs);
        return;
      }

      // Assert that the bucket replication ID of the command is correct
      if (!bucketReplicationId.equals(bucketReplicationInfo.getId())) {
        LOG.warn("The BucketReplicationTaskCommand replication ID {} is not the same as " +
                "bucket replication ID {} for same parameters",
            bucketReplicationTaskCommand.getReplicationId(), bucketReplicationInfo.getId());
        return;
      }

      BucketReplicationStage commandBucketReplicationStage = bucketReplicationTaskCommand.getBucketReplicationStage();

      // TODO(BR): Comparing replication stage might not be enough since incremental replication stage
      //  can be repeated. This means some commands from the previous incremental replication
      //  can be sent here.
      if (!commandBucketReplicationStage.equals(bucketReplicationInfo.getBucketReplicationStage())) {
        LOG.warn("Failed BucketReplicationTaskCommand {} stage {} is not the same as the current " +
                "bucket replication {} stage {}, do nothing", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getBucketReplicationStage(), bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStage());
        return;
      }

      // TODO(BR): If the bucket replication status is FAILING , we should move the command under FAILED commands
      //  regardless of whether the command can be retried

      BucketReplicationStatus bucketReplicationStatus = bucketReplicationInfo.getBucketReplicationStatus();
      if (bucketReplicationStatus.equals(BucketReplicationStatus.FAILED)) {
        // if the bucket replication status is FAILED, we can ignore it since transition between FAILING -> FAILED
        // guarantees that there are no pending / executing commands
        LOG.warn("Skipping BucketReplicationTaskCommand {} since the current " +
            "replication {} status is FAILED", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getReplicationId());
        return;
      }

      // Handle top-level command unretriable failures
      if (!isRetriable(statusInfo.getResultCode())) {
        LOG.warn("Failed BucketReplicationTaskCommand {} for bucket replication {} due to unretriable or " +
                "unspecified result. CommandResultCode: {}, RetryCount: {}", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getReplicationId(),
            statusInfo.getResultCode(), bucketReplicationTaskCommand.getRetryCount());
        handleTaskUpdate(bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.FAILED,
            jobworkerDetails.getUuid(), bucketReplicationTaskCommand, Collections.emptyList(),
            Collections.emptyList());
        return;
      }

      // Handle either top-level retriable failures or partial replications
      TaskUpdateType taskUpdateType = TaskUpdateType.RETRY;
      List<String> batchReplicationRetryKeys = new ArrayList<>();
      List<DiffReportEntryProto> incrementalReplicationRetryDiffs = new ArrayList<>();
      if (statusInfo.getResultCode().equals(CommandResultCode.PARTIAL_REPLICATIONS)) {
        LOG.debug("Partially replications detected for BucketReplicationTaskCommand {}",
            bucketReplicationTaskCommand.getId());
        BucketReplicationTaskResultsProto bucketReplicationTaskResults = executionResultsProto != null
            ? executionResultsProto.getBucketReplicationTaskResults()
            : BucketReplicationTaskResultsProto.getDefaultInstance();
        taskUpdateType = handlePartialFailedReplication(bucketReplicationTaskCommand, bucketReplicationTaskResults,
            batchReplicationRetryKeys, incrementalReplicationRetryDiffs);
      }

      if (isExceedRetryCount(bucketReplicationTaskCommand)) {
        // Even if the retry count is exceeded, we also want to have the previous partial replicated keys / diffs
        // since we might want to retry these commands in the future
        LOG.warn("Failed BucketReplicationTaskCommand {} for exceeding the " +
                "max retry count. CommandResultCode: {}, RetryCount: {}", bucketReplicationTaskCommand.getId(),
            statusInfo.getResultCode(), bucketReplicationTaskCommand.getRetryCount());
        taskUpdateType = TaskUpdateType.FAILED;
      }

      handleTaskUpdate(bucketReplicationArgs, bucketReplicationInfo, taskUpdateType,
          jobworkerDetails.getUuid(), bucketReplicationTaskCommand, batchReplicationRetryKeys,
          incrementalReplicationRetryDiffs);
      // TODO(BR): If the jobworker is slow, we can have a mechanism to exclude some jobworkers
    } catch (Exception e) {
      // TODO(BR): We might need to handle this better
      LOG.error("Cannot handle failed command {} for bucket replication {} ", bucketReplicationTaskCommand.getId(),
          bucketReplicationId, e);
    }
  }

  @Override
  public void onCommandExecuting(JobworkerCommandInfo statusInfo, JobworkerDetails jobworkerDetails) {
    // This can be used by the jobworker to report its replication progress to the master.
    if (!(statusInfo.getCommand() instanceof BucketReplicationTaskCommand)) {
      LOG.warn("Ignore the executing command {} as it is not a bucket replication task command",
          statusInfo.getCommandId());
      return;
    }
    LOG.debug("Bucket replication task command {} executing on Jobworker: {}, error code: {}, error message: {}",
        statusInfo.getCommandId(), jobworkerDetails.getUuidString(),
        statusInfo.getResultCode(), statusInfo.getMessage());
    final BucketReplicationTaskCommand bucketReplicationTaskCommand =
        (BucketReplicationTaskCommand) statusInfo.getCommand();
    final String bucketReplicationId = bucketReplicationTaskCommand.getReplicationId();
    final OmBucketReplicationArgs bucketReplicationArgs = bucketReplicationTaskCommand.toBucketReplicationArgs();
    try {
      if (!isLeaderReadyInCommandTerm(statusInfo)) {
        return;
      }

      OmBucketReplicationInfo bucketReplicationInfo = getBucketReplicationInfo(bucketReplicationArgs);
      if (bucketReplicationInfo == null) {
        LOG.warn("Encountered an executing command for a bucket args {} that does not exist, ignoring it",
            bucketReplicationArgs);
        return;
      }

      // Assert that the bucket replication ID of the command is correct
      if (!bucketReplicationId.equals(bucketReplicationInfo.getId())) {
        LOG.warn("The BucketReplicationTaskCommand replication ID {} is not the same as " +
                "bucket replication ID {} for same parameters",
            bucketReplicationTaskCommand.getReplicationId(), bucketReplicationInfo.getId());
        return;
      }

      if (!bucketReplicationTaskCommand.getBucketReplicationStage().equals(
          bucketReplicationInfo.getBucketReplicationStage())) {
        LOG.warn("The BucketReplicationTaskCommand {} for stage {} is not the same as the current " +
                "bucket replication {} stage {}, do nothing", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getBucketReplicationStage(), bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStage());
        return;
      }

      TaskUpdateEntry taskUpdateEntry = getTaskUpdateEntry(
          jobworkerDetails.getUuid(), bucketReplicationTaskCommand, TaskUpdateType.JW_COMMAND_EXECUTING, null, null,
          statusInfo.getLastStatusUpdateTime());
      BucketReplicationUtils.sendTaskUpdateRequest(ozoneManager, clientId,
          callId.incrementAndGet(), bucketReplicationArgs, bucketReplicationInfo,
          TaskUpdateType.JW_COMMAND_EXECUTING, Collections.singletonList(taskUpdateEntry),
          getFailedResultCode(bucketReplicationTaskCommand.getBucketReplicationStage()));
    } catch (Exception e) {
      // TODO(BR): We might need to handle this better
      LOG.error("Cannot handle executing command {} for bucket replication {} ", bucketReplicationTaskCommand.getId(),
          bucketReplicationId, e);
    }
  }

  @Override
  public void onStatusUpdateTimeout(JobworkerCommandInfo statusInfo, UUID jobworkerUuid) {
    if (!(statusInfo.getCommand() instanceof BucketReplicationTaskCommand)) {
      LOG.warn("Ignore the failed command {} as it is not a bucket replication task command",
          statusInfo.getCommandId());
      return;
    }

    LOG.warn("Bucket replication task command {} timed out on JobWorker {}. " +
            "JobWorker may be unresponsive or command is stuck.",
        statusInfo.getCommandId(), jobworkerUuid);

    final BucketReplicationTaskCommand bucketReplicationTaskCommand =
        (BucketReplicationTaskCommand) statusInfo.getCommand();
    final String bucketReplicationId = bucketReplicationTaskCommand.getReplicationId();
    final OmBucketReplicationArgs bucketReplicationArgs = bucketReplicationTaskCommand.toBucketReplicationArgs();
    try {
      // Commands dropped on a leadership change are reported here as well, they are ignored by the term check
      if (!isLeaderReadyInCommandTerm(statusInfo)) {
        return;
      }

      OmBucketReplicationInfo bucketReplicationInfo = getBucketReplicationInfo(bucketReplicationArgs);
      if (bucketReplicationInfo == null) {
        LOG.warn("Encountered a timeout command for a bucket args {} that does not exist, ignoring it",
            bucketReplicationArgs);
        return;
      }

      // Assert that the bucket replication ID of the command is correct
      if (!bucketReplicationId.equals(bucketReplicationInfo.getId())) {
        LOG.warn("The BucketReplicationTaskCommand replication ID {} is not the same as " +
                "bucket replication ID {} for same parameters",
            bucketReplicationTaskCommand.getReplicationId(), bucketReplicationInfo.getId());
        return;
      }

      BucketReplicationStage commandBucketReplicationStage = bucketReplicationTaskCommand.getBucketReplicationStage();

      // This is just quick sanity check, since incremental replication stage can be run multiple times
      // the task update request will ensure that the old commands from old tasks will be ignored
      if (!commandBucketReplicationStage.equals(bucketReplicationInfo.getBucketReplicationStage())) {
        LOG.warn("Failed BucketReplicationTaskCommand {} stage {} is not the same as the current " +
                "bucket replication {} stage {}, do nothing", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getBucketReplicationStage(), bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStage());
        return;
      }

      // TODO(BR): If the bucket replication status is FAILING , we should move the command under FAILED commands
      //  regardless of whether the command can be retried

      BucketReplicationStatus bucketReplicationStatus = bucketReplicationInfo.getBucketReplicationStatus();
      if (bucketReplicationStatus.equals(BucketReplicationStatus.FAILED)) {
        // if the bucket replication status is FAILED, we can ignore it since transition between FAILING -> FAILED
        // guarantees that there are no executing commands
        LOG.debug("Skipping BucketReplicationTaskCommand {} since the current " +
                "replication {} status is FAILED", bucketReplicationTaskCommand.getId(),
            bucketReplicationTaskCommand.getReplicationId());
        return;
      }

      TaskUpdateType taskUpdateType = TaskUpdateType.RETRY;
      if (isExceedRetryCount(bucketReplicationTaskCommand)) {
        LOG.warn("Failed timeout BucketReplicationTaskCommand {} for exceeding the " +
                "max retry count. CommandResultCode: {}, RetryCount: {}", bucketReplicationTaskCommand.getId(),
            statusInfo.getResultCode(), bucketReplicationTaskCommand.getRetryCount());
        taskUpdateType = TaskUpdateType.FAILED;
      }

      handleTaskUpdate(bucketReplicationArgs, bucketReplicationInfo, taskUpdateType,
          jobworkerUuid, bucketReplicationTaskCommand, null, null);
      // TODO(BR): If the jobworker is slow, we can have a mechanism to exclude some jobworkers
    } catch (Exception e) {
      // TODO(BR): We might need to handle this better
      LOG.error("Cannot handle failed command {} for bucket replication {} ", bucketReplicationTaskCommand.getId(),
          bucketReplicationId, e);
    }
  }

  /**
   * Persisted state must only be changed by the ready leader. The command must also come from the current term,
   * since commands from an older term were dropped on the leadership change and the work is re-issued from the
   * persisted replication tasks.
   */
  private boolean isLeaderReadyInCommandTerm(JobworkerCommandInfo statusInfo) {
    OptionalLong term = ozoneManager.getJobworkerLeaderTracker().getTermIfReady();
    if (!term.isPresent()) {
      LOG.debug("Current OM is not the ready leader, ignore command {}", statusInfo.getCommandId());
      return false;
    }
    if (term.getAsLong() != statusInfo.getTerm()) {
      LOG.debug("Ignore command {} sent in term {}, the current term is {}", statusInfo.getCommandId(),
          statusInfo.getTerm(), term.getAsLong());
      return false;
    }
    return true;
  }

  private boolean isRetriable(CommandResultCode resultCode) {
    if (resultCode == null) {
      return false;
    }
    Preconditions.checkArgument(!resultCode.equals(CommandResultCode.SUCCESS),
        "Only failed resultCode is allowed to be checked");
    switch (resultCode) {
    case UNKNOWN_CODE: // UNKNOWN_CODE is the default enum
    case OTHER_ERROR:
    case VOLUME_NOT_FOUND:
    case BUCKET_NOT_FOUND:
    case KEY_NOT_FOUND:
    case PERMISSION_DENIED:
    case TYPE_MISMATCH:
    case UNEXPECTED_ERROR:
    case INVALID_COMMAND:
    case UNSUPPORTED_OM_SERVICE:
    case KEY_GENERATION_MISMATCH:
    case SNAPSHOT_NOT_FOUND:
    case SNAPSHOT_NOT_ACTIVE:
    case SNAPDIFF_NOT_DONE:
    case INVALID_SNAPDIFF_TYPE:
    case KEY_ALREADY_EXISTS:
    case INVALID_KEY_NAME:
    case KEY_RENAME_ERROR:
    case QUOTA_EXCEEDED:
      return false;
    case COMMAND_EXPIRED:
    case COMMAND_REJECTED:
    case STALE_TERM:
    case IO_TIMEOUT:
    case CLIENT_CREATION_FAILED:
    case COMMAND_QUEUE_FULL:
    case PARTIAL_REPLICATIONS:
      return true;
    default:
      LOG.error("CommandResultCode {} is not categorized as retriable or not.", resultCode);
      return false;
    }
  }

  /**
   * This method will handle the partial failed replication and populate the passed retry keys lists which will be
   * used for the subsequent retry command.
   * @return TaskUpdateType.RETRY if the task should be retried, TaskUpdateType.FAILED if the command should fail
   */
  private TaskUpdateType handlePartialFailedReplication(BucketReplicationTaskCommand bucketReplicationTaskCommand,
      BucketReplicationTaskResultsProto bucketReplicationTaskResults,
      List<String> batchReplicationRetryKeys, List<DiffReportEntryProto> incrementalReplicationRetryDiffs) {
    BucketReplicationStageProto bucketReplicationStage = bucketReplicationTaskResults.getBucketReplicationStage();
    TaskUpdateType taskUpdateType = TaskUpdateType.RETRY;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      if (!bucketReplicationTaskResults.hasInitialBatchReplicationResults()) {
        LOG.error("Encountered an initial batch replication task results with empty result for " +
            "bucket replication task command: {}", bucketReplicationTaskCommand.getId());
        return TaskUpdateType.FAILED;
      }

      InitialBatchReplicationResultsProto initialBatchReplicationResults =
          bucketReplicationTaskResults.getInitialBatchReplicationResults();

      if (initialBatchReplicationResults.getReplicatedKeyCount() == 0 &&
          bucketReplicationTaskCommand.getRetryCount() == 0) {
        // This is an optimization. If the command result code is PARTIAL_REPLICATION_FAILURES,
        // but there are 0 replicated key counts, we assume the whole command fails and simply retry ONLY IF
        // the retry count is 0. This would trigger a full batch split replication even if there are some failed keys.
        // The purpose is to save OM DB and network overhead of storing and transmitting the failed keys.
        // Note that this is only applied for the response to the first initial command.
        // We should not fallback to full batch split replication if the failed command is a retry command,
        // since we don't know whether the previous retries have replicated any commands, and doing full batch
        // split replications might potentially cause unnecessary replications.
        // TODO(BR): Currently we will retry even if there are some unretriable exceptions,
        //  we might need to change this behavior
        // TODO(BR): We can check the previous retry command (the one sent) and if the previous retry
        //  command also have zero replicated key count or it's a full replication, then we can retry the whole
        //  batch split command, but this might add complexity.
        LOG.debug("The bucket replication task command {} fails with partially replicated but it has zero " +
                "replicated key and zero retry, will try to resend full batch split replication command",
            bucketReplicationTaskCommand.getId());
        return TaskUpdateType.RETRY;
      }

      for (BatchReplicationKeyResult failedKey: initialBatchReplicationResults.getFailedKeysList()) {
        // Currently, even if we encountered a key that will cause the whole command to be marked
        //  as failed, we are still adding the subsequent retriable commands since we might be interested
        //  to retry these failed keys.
        // TODO(BR): We might want to include the unretriable keys as well
        if (!isRetriable(failedKey.getResultCode())) {
          LOG.warn("Encountered a failed key {} with unretriable result {} for " +
                  "bucket replication task command {}", failedKey.getKeyName(),
              failedKey.getResultCode(), bucketReplicationTaskCommand.getId());
          taskUpdateType = TaskUpdateType.FAILED;
        } else {
          LOG.debug("Encountered a failed key {} with retriable result {} for bucket replication task command {}",
              failedKey.getKeyName(), failedKey.getResultCode(), bucketReplicationTaskCommand.getId());
          batchReplicationRetryKeys.add(failedKey.getKeyName());
        }
      }
      return taskUpdateType;
    case INCREMENTAL_REPLICATION:
      if (!bucketReplicationTaskResults.hasIncrementalReplicationResults()) {
        LOG.error("Encountered an incremental replication task results with empty result.");
        return TaskUpdateType.FAILED;
      }

      IncrementalReplicationResultsProto incrementalReplicationResults =
          bucketReplicationTaskResults.getIncrementalReplicationResults();
      if (incrementalReplicationResults.getReplicatedDiffCount() == 0 &&
          bucketReplicationTaskCommand.getRetryCount() == 0) {
        LOG.debug("The bucket replication task command {} fails with partially replicated but it has zero " +
                "replicated diff and zero retry, will try to resend full incremental split replication",
            bucketReplicationTaskCommand.getId());
        return TaskUpdateType.RETRY;
      }

      for (IncrementalReplicationKeyResult failedDiff : incrementalReplicationResults.getFailedDiffsList()) {
        if (!isRetriable(failedDiff.getResultCode())) {
          LOG.warn("Encountered a failed diff {} with unretriable result {} for " +
                  "bucket replication task command {}", failedDiff.getDiffEntry(),
              failedDiff.getResultCode(), bucketReplicationTaskCommand.getId());
          taskUpdateType = TaskUpdateType.FAILED;
        } else {
          LOG.debug("Encountered a failed diff {} with retriable result {} for bucket replication task command {}",
              failedDiff.getDiffEntry(), failedDiff.getResultCode(), bucketReplicationTaskCommand.getId());
          incrementalReplicationRetryDiffs.add(failedDiff.getDiffEntry());
        }
      }
      return taskUpdateType;
    case LIVE_REPLICATION:
    default:
      LOG.warn("Encountered a partial replication with a invalid replication stage {}", bucketReplicationStage);
      return TaskUpdateType.FAILED;
    }
  }

  private boolean isExceedRetryCount(BucketReplicationTaskCommand bucketReplicationTaskCommand) {
    switch (bucketReplicationTaskCommand.getBucketReplicationStage()) {
    case BATCH_REPLICATION:
      return bucketReplicationTaskCommand.getRetryCount() >= batchReplicationMaxRetryCount;
    case INCREMENTAL_REPLICATION:
      return bucketReplicationTaskCommand.getRetryCount() >= incrementalReplicationMaxRetryCount;
    case LIVE_REPLICATION:
    default:
      return true;
    }
  }

  private void handleTaskUpdate(OmBucketReplicationArgs bucketReplicationArgs,
      OmBucketReplicationInfo bucketReplicationInfo, TaskUpdateType taskUpdateType,
      UUID jobworkerUUID, BucketReplicationTaskCommand bucketReplicationTaskCommand,
      List<String> batchReplicationRetryKeys, List<DiffReportEntryProto> incrementalReplicationDiffs)
      throws Exception {
    TaskUpdateEntry taskUpdateEntry = getTaskUpdateEntry(jobworkerUUID, bucketReplicationTaskCommand, taskUpdateType,
        batchReplicationRetryKeys, incrementalReplicationDiffs);
    BucketReplicationUtils.sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
        bucketReplicationArgs, bucketReplicationInfo, taskUpdateType,
        Collections.singletonList(taskUpdateEntry), ResultCodes.REPLICATION_TASK_UPDATE_FAILS);

    if (taskUpdateType.equals(TaskUpdateType.FAILED)) {
      if (bucketReplicationInfo.getBucketReplicationStatus().equals(BucketReplicationStatus.FAILING)) {
        LOG.debug("The bucket replication {} status is already FAILING, no need to update the replication status",
            bucketReplicationInfo);
      } else {
        LOG.info("Update the bucket replication {} status to FAILING from task {}", bucketReplicationInfo,
            bucketReplicationTaskCommand.getTaskId());
        BucketReplicationUtils.updateBucketReplicationStatus(ozoneManager, clientId,
            callId.incrementAndGet(), bucketReplicationInfo, BucketReplicationStatus.FAILING);
      }
    }
  }

  private TaskUpdateEntry getTaskUpdateEntry(UUID jobworkerUUID,
      BucketReplicationTaskCommand bucketReplicationTaskCommand, TaskUpdateType taskUpdateType,
      List<String> batchReplicationRetryKeys, List<DiffReportEntryProto> incrementalReplicationRetryDiffs)
      throws OMException {
    return getTaskUpdateEntry(jobworkerUUID, bucketReplicationTaskCommand, taskUpdateType,
        batchReplicationRetryKeys, incrementalReplicationRetryDiffs, Time.now());
  }

  private TaskUpdateEntry getTaskUpdateEntry(UUID jobworkerUUID,
      BucketReplicationTaskCommand bucketReplicationTaskCommand, TaskUpdateType taskUpdateType,
      List<String> batchReplicationRetryKeys, List<DiffReportEntryProto> incrementalReplicationRetryDiffs,
      long modificationTime) throws OMException {
    TaskUpdateEntry taskUpdateEntry;
    int retryTimes = bucketReplicationTaskCommand.getRetryCount() +
        (taskUpdateType.equals(TaskUpdateType.RETRY) ? 1 : 0);
    switch (bucketReplicationTaskCommand.getBucketReplicationStage()) {
    case BATCH_REPLICATION:
      InitialBatchReplicationTaskCommand batchReplicationTaskCommand =
          bucketReplicationTaskCommand.getInitialBatchReplicationTaskCommand();
      OzoneManagerProtocolProtos.BatchReplicationTask.Builder batchReplicationTask =
          OzoneManagerProtocolProtos.BatchReplicationTask.newBuilder()
              .setTaskId(bucketReplicationTaskCommand.getTaskId())
              .setCommandId(bucketReplicationTaskCommand.getId())
              .setJobworkerId(HddsProtos.UUID.newBuilder()
                  .setMostSigBits(jobworkerUUID.getMostSignificantBits())
                  .setLeastSigBits(jobworkerUUID.getLeastSignificantBits()))
              .setStartKey(batchReplicationTaskCommand.getStartKey())
              .setNumOfEntries(batchReplicationTaskCommand.getNumOfEntries())
              .setRetryTimes(retryTimes)
              .setModificationTime(modificationTime);
      if (batchReplicationRetryKeys != null && !batchReplicationRetryKeys.isEmpty()) {
        batchReplicationTask.addAllRetryKeys(batchReplicationRetryKeys);
      }
      taskUpdateEntry = TaskUpdateEntry.newBuilder()
          .setBatchReplicationTask(batchReplicationTask)
          .build();
      break;
    case INCREMENTAL_REPLICATION:
      IncrementalReplicationTaskCommand incrementalReplicationTaskCommand =
          bucketReplicationTaskCommand.getIncrementalReplicationTaskCommand();
      OzoneManagerProtocolProtos.IncrementalReplicationTask.Builder incrementalReplicationTask =
          OzoneManagerProtocolProtos.IncrementalReplicationTask.newBuilder()
              .setTaskId(bucketReplicationTaskCommand.getTaskId())
              .setCommandId(bucketReplicationTaskCommand.getId())
              .setJobworkerId(HddsProtos.UUID.newBuilder()
                  .setMostSigBits(jobworkerUUID.getMostSignificantBits())
                  .setLeastSigBits(jobworkerUUID.getLeastSignificantBits()))
              .setDiffToken(incrementalReplicationTaskCommand.getToken())
              .setNumOfEntries(incrementalReplicationTaskCommand.getPageSize())
              .setRetryTimes(retryTimes)
              .setModificationTime(modificationTime);
      if (incrementalReplicationRetryDiffs != null && !incrementalReplicationRetryDiffs.isEmpty()) {
        incrementalReplicationTask.addAllRetryDiffs(incrementalReplicationRetryDiffs);
      }
      taskUpdateEntry = TaskUpdateEntry.newBuilder()
          .setIncrementalReplicationTask(incrementalReplicationTask)
          .build();
      break;
    case LIVE_REPLICATION:
    default:
      throw new OMException("Bucket replication stage " + bucketReplicationTaskCommand.getBucketReplicationStage()
          + " has not been implemented", ResultCodes.NOT_SUPPORTED_OPERATION);
    }
    return taskUpdateEntry;
  }

  private ResultCodes getFailedResultCode(BucketReplicationStage bucketReplicationStage) throws OMException {
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      return ResultCodes.INITIAL_BATCH_REPLICATION_FAILS;
    case INCREMENTAL_REPLICATION:
      return ResultCodes.INCREMENTAL_REPLICATION_FAILS;
    default:
      throw new OMException("Bucket replication stage " + bucketReplicationStage
          + " has not been implemented", ResultCodes.NOT_SUPPORTED_OPERATION);
    }
  }

  private OmBucketReplicationInfo getBucketReplicationInfo(OmBucketReplicationArgs bucketReplicationArgs)
      throws IOException {
    try {
      return bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    } catch (OMException e) {
      if (e.getResult().equals(ResultCodes.BUCKET_REPLICATION_NOT_FOUND)) {
        return null;
      }
      throw e;
    }
  }

}
