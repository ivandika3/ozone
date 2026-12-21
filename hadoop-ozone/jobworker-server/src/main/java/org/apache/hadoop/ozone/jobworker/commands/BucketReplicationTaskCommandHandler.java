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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.apache.hadoop.ozone.OzoneConsts.OM_SNAPSHOT_INDICATOR;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SERVICE_IDS_KEY;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BatchReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BucketReplicationTaskResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandExecutionResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandResultCode;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandStatus;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.InitialBatchReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerIncrementalReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerInitialBatchReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.BucketReplicationStageProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto.DiffTypeProto;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport.DiffReportEntry;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientProvider;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.OzoneSnapshot;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.jobworker.JobworkerConfiguration;
import org.apache.hadoop.ozone.jobworker.JobworkerConnectionManager;
import org.apache.hadoop.ozone.jobworker.JobworkerStateContext;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo.SnapshotStatus;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handler for bucket replication task commands.
 * Responsible for the actual replications from the source to the target bucket.
 * The source snapshot keys and snapdiff pages are read through the normal (leader routed) OM client APIs
 * of the source OM service.
 * TODO(BR): Handle interrupts
 */
public class BucketReplicationTaskCommandHandler extends AbstractJobworkerCommandHandler {

  private static final Logger LOG =
      LoggerFactory.getLogger(BucketReplicationTaskCommandHandler.class);

  private final ExecutorService executorService;
  private final int bufferSize;
  private final OzoneClientProvider ozoneClientProvider;
  private final Collection<String> serviceIdList;

  public BucketReplicationTaskCommandHandler(ExecutorService executorService,
      ConfigurationSource conf, OzoneClientProvider ozoneClientProvider) {
    super(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand, executorService);
    this.executorService = executorService;
    JobworkerConfiguration jwConf =
        conf.getObject(JobworkerConfiguration.class);
    int size = jwConf.getBucketReplicationBufferSize();
    if (size <= 0) {
      LOG.warn("Buffer size is set to default: {}", IOUtils.DEFAULT_BUFFER_SIZE);
      size = IOUtils.DEFAULT_BUFFER_SIZE;
    }
    this.bufferSize = size;
    this.ozoneClientProvider = ozoneClientProvider;
    this.serviceIdList = conf.getTrimmedStringCollection(OZONE_OM_SERVICE_IDS_KEY);
  }

  public static BucketReplicationTaskCommandHandler create(String threadNamePrefix, ConfigurationSource conf) {
    JobworkerConfiguration jwConf =
        conf.getObject(JobworkerConfiguration.class);
    int threadPoolSize = jwConf.getBucketReplicationMaxThreadPoolSize();
    int maxQueueSize = jwConf.getBucketReplicationThreadMaxQueueSize();

    ThreadFactory threadFactory = new ThreadFactoryBuilder()
        .setNameFormat(threadNamePrefix + "BucketReplicationTaskCommandHandler-%d")
        .setDaemon(true)
        .build();
    ExecutorService executorService = new ThreadPoolExecutor(
        threadPoolSize, threadPoolSize, 10, TimeUnit.MINUTES,
        new LinkedBlockingQueue<>(maxQueueSize), threadFactory, new ThreadPoolExecutor.AbortPolicy()
    );
    return new BucketReplicationTaskCommandHandler(executorService, conf, new OzoneClientProvider(conf));
  }

  @Override
  protected boolean processCommand(JobworkerCommand<?> command, JobworkerStateContext context,
      JobworkerConnectionManager connectionManager) throws Exception {
    BucketReplicationTaskJobworkerCommand replicationCommand = toReplicationCommand(command, context);
    if (replicationCommand == null) {
      return false;
    }
    return executeBucketReplication(replicationCommand, context);
  }

  @Override
  public void stop() {
    executorService.shutdownNow();
    ozoneClientProvider.stop();
  }

  /**
   * Decodes the bucket replication task command from the OM command envelope.
   * @return the decoded command, or null if the command is invalid.
   */
  @Nullable
  private BucketReplicationTaskJobworkerCommand toReplicationCommand(JobworkerCommand<?> command,
      JobworkerStateContext context) {
    if (command instanceof BucketReplicationTaskJobworkerCommand) {
      return (BucketReplicationTaskJobworkerCommand) command;
    }
    if (command.getProto() instanceof OMJobworkerCommandProto &&
        ((OMJobworkerCommandProto) command.getProto()).hasJobworkerBucketReplicationTaskCommand()) {
      BucketReplicationTaskJobworkerCommand replicationCommand = BucketReplicationTaskJobworkerCommand.fromOMCommand(
          (OMJobworkerCommandProto) command.getProto(), command.getOmServiceId(), command.getTerm());
      // The command status is tracked by the command ID, so it must be the same as the envelope command ID
      if (replicationCommand.getId() == command.getId()) {
        return replicationCommand;
      }
    }
    updateCommandStatus(context, command, CommandStatus.Status.FAILED,
        "Unexpected command type", CommandResultCode.INVALID_COMMAND);
    LOG.error("Expected a valid bucket replication task command, got {}", command);
    return null;
  }

  private boolean executeBucketReplication(BucketReplicationTaskJobworkerCommand command,
      JobworkerStateContext context) {
    BucketReplicationStageProto bucketReplicationStage = command.getBucketReplicationStage();
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      return executeBatchReplicationCommand(command, context);
    case INCREMENTAL_REPLICATION:
      return executeIncrementalReplicationCommand(command, context);
    case LIVE_REPLICATION:
    case INVALID_REPLICATION_STAGE:
    default:
      updateCommandStatus(context, command, CommandStatus.Status.FAILED,
          "Unexpected replication stage " + bucketReplicationStage, CommandResultCode.INVALID_COMMAND);
      LOG.error("Received invalid replication stage {}", bucketReplicationStage);
      return false;
    }
  }

  private boolean executeBatchReplicationCommand(BucketReplicationTaskJobworkerCommand command,
      JobworkerStateContext context) {
    if (command.getInitialBatchReplicationTaskCommand() == null) {
      updateCommandStatus(context, command, CommandStatus.Status.FAILED,
          "Batch replication command is not specified", CommandResultCode.INVALID_COMMAND);
      LOG.error("Batch replication command is not specified for command {}", command);
      return false;
    }

    String sourceServiceId = command.getSourceOmServiceId();
    String targetServiceId = command.getTargetOMServiceId();

    if (!hasValidServiceIds(command, context)) {
      return false;
    }

    OzoneClient sourceClient;
    OzoneClient targetClient;
    try {
      sourceClient = ozoneClientProvider.getOzoneClient(sourceServiceId);
      targetClient = ozoneClientProvider.getOzoneClient(targetServiceId);
    } catch (IOException e) {
      updateCommandStatus(context, command, CommandStatus.Status.FAILED, e.getMessage(),
          CommandResultCode.CLIENT_CREATION_FAILED);
      LOG.error("Failed to get OzoneClient", e);
      return false;
    }

    String sourceVolumeName = command.getSourceVolume();
    String sourceBucketName = command.getSourceBucket();
    String targetVolumeName = command.getTargetVolumeName();
    String targetBucketName = command.getTargetBucketName();

    OzoneBucket sourceBucket;
    try {
      sourceBucket = sourceClient.getObjectStore().getVolume(sourceVolumeName).getBucket(sourceBucketName);
    } catch (IOException e) {
      LOG.error("Exception when getting the source volume {} or bucket {} from OM service {}",
          sourceVolumeName, sourceBucketName, sourceServiceId, e);
      return handleIOExceptionAndUpdateCommandStatus(e, command, context);
    }

    OzoneBucket targetBucket;
    try {
      targetBucket = targetClient.getObjectStore().getVolume(targetVolumeName).getBucket(targetBucketName);
    } catch (IOException e) {
      LOG.error("Exception when getting the target volume {} or bucket {} from OM service {}",
          targetVolumeName, targetBucketName, targetServiceId, e);
      return handleIOExceptionAndUpdateCommandStatus(e, command, context);
    }

    JobworkerInitialBatchReplicationTaskCommandProto batchReplicationTaskCommand =
        command.getInitialBatchReplicationTaskCommand();
    OzoneSnapshot sourceSnapshot = getActiveSnapshot(sourceClient, command, context,
        batchReplicationTaskCommand.getSourceSnapshot(), "Source");
    if (sourceSnapshot == null) {
      return false;
    }

    final String snapshotKeyPrefix = getSnapshotPrefix(sourceSnapshot.getName());
    InitialBatchReplicationResultsProto.Builder batchReplicationResults =
        InitialBatchReplicationResultsProto.newBuilder();
    int replicatedKeyCount = 0;
    try {
      List<String> sourceKeyNames;
      if (batchReplicationTaskCommand.getRetryKeysCount() > 0) {
        // Partial replication retry command
        sourceKeyNames = batchReplicationTaskCommand.getRetryKeysList();
      } else {
        // Full batch replication
        sourceKeyNames = listSnapshotKeys(sourceClient, sourceBucket, snapshotKeyPrefix,
            batchReplicationTaskCommand.getStartKey(), batchReplicationTaskCommand.getNumOfEntries());
      }
      for (String sourceKeyName : sourceKeyNames) {
        BatchReplicationKeyResult.Builder replicateKeyResult =
            BatchReplicationKeyResult.newBuilder().setKeyName(sourceKeyName);
        String normalizedName = StringUtils.removeStart(sourceKeyName, snapshotKeyPrefix);
        CommandResultCode resultCode = replicateKey(sourceBucket, targetBucket, sourceKeyName, normalizedName);
        if (resultCode.equals(CommandResultCode.SUCCESS)) {
          replicatedKeyCount++;
        } else {
          replicateKeyResult.setResultCode(resultCode);
          batchReplicationResults.addFailedKeys(replicateKeyResult);
        }
      }
    } catch (IOException e) {
      return handleIOExceptionAndUpdateCommandStatus(e, command, context);
    } finally {
      setExecutionResults(context, command,
          CommandExecutionResultsProto.newBuilder()
            .setBucketReplicationTaskResults(
                BucketReplicationTaskResultsProto.newBuilder()
                    .setTaskId(command.getTaskId())
                    .setReplicationId(command.getBucketReplicationId())
                    .setBucketReplicationStage(command.getBucketReplicationStage())
                    .setInitialBatchReplicationResults(
                        batchReplicationResults
                            .setReplicatedKeyCount(replicatedKeyCount)
                    )
            ).build());
      if (batchReplicationResults.getFailedKeysCount() > 0) {
        // If the command status is already FAILED, this will not take any effect, which is what we want.
        updateCommandStatus(context, command, CommandStatus.Status.FAILED,
            "Partial key failures during batch replication", CommandResultCode.PARTIAL_REPLICATIONS);
      }
    }
    return batchReplicationResults.getFailedKeysCount() == 0;
  }

  /**
   * List the snapshot keys of a batch replication split.
   * The split start key is the full snapshot key name of the first key in the split, so it is inclusive
   * ("" means the beginning of the snapshot), unlike the OM listKeys previous key which is exclusive.
   */
  private static List<String> listSnapshotKeys(OzoneClient sourceClient, OzoneBucket sourceBucket,
      String snapshotKeyPrefix, String startKey, int numOfEntries) throws IOException {
    List<String> sourceKeyNames = new ArrayList<>();
    int remaining = numOfEntries;
    if (StringUtils.isNotEmpty(startKey) && remaining > 0) {
      sourceKeyNames.add(startKey);
      remaining--;
    }
    String prevKey = startKey;
    while (remaining > 0) {
      // OM can return fewer keys than requested (e.g. capped by the server list limit)
      List<OzoneKey> sourceKeys = sourceClient.getProxy().listKeys(sourceBucket.getVolumeName(),
          sourceBucket.getName(), snapshotKeyPrefix, prevKey, remaining);
      if (sourceKeys.isEmpty()) {
        break;
      }
      for (OzoneKey sourceKey : sourceKeys) {
        sourceKeyNames.add(sourceKey.getName());
      }
      remaining -= sourceKeys.size();
      prevKey = sourceKeys.get(sourceKeys.size() - 1).getName();
    }
    return sourceKeyNames;
  }

  private boolean executeIncrementalReplicationCommand(BucketReplicationTaskJobworkerCommand command,
      JobworkerStateContext context) {
    if (command.getIncrementalReplicationTaskCommand() == null) {
      updateCommandStatus(context, command, CommandStatus.Status.FAILED,
          "Incremental replication command is not specified", CommandResultCode.INVALID_COMMAND);
      LOG.error("Incremental replication command is not specified for command {}", command);
      return false;
    }

    String sourceServiceId = command.getSourceOmServiceId();
    String targetServiceId = command.getTargetOMServiceId();

    if (!hasValidServiceIds(command, context)) {
      return false;
    }

    OzoneClient sourceClient;
    OzoneClient targetClient;
    try {
      sourceClient = ozoneClientProvider.getOzoneClient(sourceServiceId);
      targetClient = ozoneClientProvider.getOzoneClient(targetServiceId);
    } catch (IOException e) {
      updateCommandStatus(context, command, CommandStatus.Status.FAILED, e.getMessage(),
          CommandResultCode.CLIENT_CREATION_FAILED);
      LOG.error("Failed to get OzoneClient", e);
      return false;
    }

    String sourceVolumeName = command.getSourceVolume();
    String sourceBucketName = command.getSourceBucket();
    String targetVolumeName = command.getTargetVolumeName();
    String targetBucketName = command.getTargetBucketName();

    OzoneBucket sourceBucket;
    try {
      sourceBucket = sourceClient.getObjectStore().getVolume(sourceVolumeName).getBucket(sourceBucketName);
    } catch (IOException e) {
      LOG.error("Exception when getting the source volume {} or bucket {} from OM service {}",
          sourceVolumeName, sourceBucketName, sourceServiceId, e);
      return handleIOExceptionAndUpdateCommandStatus(e, command, context);
    }

    OzoneBucket targetBucket;
    try {
      targetBucket = targetClient.getObjectStore().getVolume(targetVolumeName).getBucket(targetBucketName);
    } catch (IOException e) {
      LOG.error("Exception when getting the target volume {} or bucket {} from OM service {}",
          targetVolumeName, targetBucketName, targetServiceId, e);
      return handleIOExceptionAndUpdateCommandStatus(e, command, context);
    }

    JobworkerIncrementalReplicationTaskCommandProto incrementalReplicationTaskCommand =
        command.getIncrementalReplicationTaskCommand();
    OzoneSnapshot previousSnapshot = getActiveSnapshot(sourceClient, command, context,
        incrementalReplicationTaskCommand.getFromSnapshot(), "Previous");
    if (previousSnapshot == null) {
      return false;
    }
    OzoneSnapshot currentSnapshot = getActiveSnapshot(sourceClient, command, context,
        incrementalReplicationTaskCommand.getToSnapshot(), "Current");
    if (currentSnapshot == null) {
      return false;
    }

    IncrementalReplicationResultsProto.Builder incrementalReplicationResults =
        IncrementalReplicationResultsProto.newBuilder();
    int replicatedDiffCount = 0;
    try {
      // OM submits the snapdiff job and waits until it is DONE before sending any commands,
      // so only the existing job result is retrieved here.
      SnapshotDiffResponse snapshotDiffResponse =
          sourceClient.getObjectStore().snapshotDiff(sourceBucket.getVolumeName(),
              sourceBucket.getName(), previousSnapshot.getName(), currentSnapshot.getName(),
              incrementalReplicationTaskCommand.getToken(), incrementalReplicationTaskCommand.getPageSize());
      if (!snapshotDiffResponse.getJobStatus().equals(JobStatus.DONE)) {
        LOG.warn("Expected the snapdiff job for source bucket {} between {} and {} to be DONE, " +
                "but the status is {}", sourceBucket.getName(), previousSnapshot.getName(), currentSnapshot.getName(),
            snapshotDiffResponse.getJobStatus().name());
        updateCommandStatus(context, command, CommandStatus.Status.FAILED,
            "Expected the snapdiff job for source bucket " + sourceBucket.getName() + " between " +
                previousSnapshot.getName() + " and " + currentSnapshot.getName() + " to be DONE, " +
                "but the status is " + snapshotDiffResponse.getJobStatus().name(),
            CommandResultCode.SNAPDIFF_NOT_DONE);
        return false;
      }

      if (snapshotDiffResponse.getSnapshotDiffReport() == null ||
          snapshotDiffResponse.getSnapshotDiffReport().getDiffList() == null) {
        LOG.warn("Snapdiff job for source bucket {} between {} and {} contains null reports", sourceBucket.getName(),
            previousSnapshot.getName(), currentSnapshot.getName());
        updateCommandStatus(context, command, CommandStatus.Status.FAILED,
            "Snapdiff job for source bucket " + sourceBucket.getName() + " between " +
                previousSnapshot.getName() + " and " + currentSnapshot.getName() + " contains null reports",
            CommandResultCode.UNEXPECTED_ERROR);
        return false;
      }

      List<DiffReportEntryProto> diffList;
      if (incrementalReplicationTaskCommand.getRetryDiffsCount() > 0) {
        // Partial replication retry command
        diffList = incrementalReplicationTaskCommand.getRetryDiffsList();
      } else {
        // Full incremental replication
        diffList = snapshotDiffResponse.getSnapshotDiffReport().getDiffList().stream()
            .map(BucketReplicationTaskCommandHandler::toDiffReportEntryProto).collect(Collectors.toList());
      }

      Map<String, DiffReportEntryProto> pendingDeletes = new HashMap<>();
      for (DiffReportEntryProto diffEntry : diffList) {
        if (diffEntry.getDiffType() == DiffTypeProto.DELETE) {
          pendingDeletes.put(diffEntry.getSourcePath(), diffEntry);
          continue;
        }
        CommandResultCode commandResultCode =
            replicateDiffEntry(sourceBucket, targetBucket, currentSnapshot.getName(), diffEntry);
        if (commandResultCode.equals(CommandResultCode.SUCCESS)) {
          replicatedDiffCount++;
        } else {
          incrementalReplicationResults.addFailedDiffs(IncrementalReplicationKeyResult.newBuilder()
              .setDiffEntry(diffEntry).setResultCode(commandResultCode));
        }
      }

      if (!pendingDeletes.isEmpty()) {
        replicatedDiffCount += deleteKeys(targetBucket, pendingDeletes, incrementalReplicationResults);
      }

    } catch (IOException e) {
      return handleIOExceptionAndUpdateCommandStatus(e, command, context);
    } finally {
      if (incrementalReplicationResults.getFailedDiffsCount() > 0) {
        // If the command status is already FAILED, updateCommandStatus will not take any effect (no-op),
        // which is what we want.
        updateCommandStatus(context, command, CommandStatus.Status.FAILED,
            "Partial key failures during incremental replication", CommandResultCode.PARTIAL_REPLICATIONS);
      }
      setExecutionResults(context, command,
          CommandExecutionResultsProto.newBuilder()
              .setBucketReplicationTaskResults(
                  BucketReplicationTaskResultsProto.newBuilder()
                      .setTaskId(command.getTaskId())
                      .setReplicationId(command.getBucketReplicationId())
                      .setBucketReplicationStage(command.getBucketReplicationStage())
                      .setIncrementalReplicationResults(
                          incrementalReplicationResults.setReplicatedDiffCount(replicatedDiffCount))
              ).build());
    }
    return incrementalReplicationResults.getFailedDiffsCount() == 0;
  }

  /**
   * Replicate a CREATE, RENAME or MODIFY snapdiff entry to the target bucket.
   */
  private CommandResultCode replicateDiffEntry(OzoneBucket sourceBucket, OzoneBucket targetBucket,
      String currentSnapshotName, DiffReportEntryProto diffEntry) {
    // TODO(BR): We might need to support batch uploads, renames, modify and group by the
    //  DiffType. So there will only be maximum 4 (approximately) unique OM requests per batch, reducing
    //  the number of OM protocol round trips.
    // Note that currently all the keys are UTF-8 encoded
    final String keyName = diffEntry.getSourcePath();
    // This is the key name after adding the snapshot key prefix to get the source key
    final String currentSnapshotKeyName = getSnapshotPrefix(currentSnapshotName) + keyName;
    switch (diffEntry.getDiffType()) {
    case CREATE:
      return replicateKey(sourceBucket, targetBucket, currentSnapshotKeyName, keyName);
    case RENAME:
      final String newKeyName = diffEntry.getTargetPath();
      if (keyName.equals(newKeyName)) {
        // TODO(BR): Find out why rename can have the same source and target path, might be
        //  when the OM UGI and Jobworker UGI is different
        LOG.warn("Encountered a rename diff with the same source and destination key {} " +
            "for source volume {}, source bucket {}, target volume {}, and target bucket {}",
            keyName, sourceBucket.getVolumeName(), sourceBucket.getName(), targetBucket.getVolumeName(),
            targetBucket.getName());
        return CommandResultCode.SUCCESS;
      }
      return renameKey(targetBucket, keyName, newKeyName);
    case MODIFY:
      return modifyKey(sourceBucket, targetBucket, currentSnapshotKeyName, keyName);
    default:
      LOG.warn("Unexpected diffType {} for SnapDiff entry {}, skipping it", diffEntry.getDiffType(), diffEntry);
      return CommandResultCode.OTHER_ERROR;
    }
  }

  /**
   * Get the snapshot of the source bucket and check that it is still active.
   * @return the active snapshot, or null if the snapshot cannot be used (the command status is updated).
   */
  @Nullable
  private OzoneSnapshot getActiveSnapshot(OzoneClient sourceClient, BucketReplicationTaskJobworkerCommand command,
      JobworkerStateContext context, String snapshotName, String snapshotDescription) {
    try {
      OzoneSnapshot snapshot = sourceClient.getObjectStore().getSnapshotInfo(
          command.getSourceVolume(), command.getSourceBucket(), snapshotName);
      if (!snapshot.getSnapshotStatus().equals(SnapshotStatus.SNAPSHOT_ACTIVE.name())) {
        updateCommandStatus(context, command, CommandStatus.Status.FAILED,
            snapshotDescription + " snapshot " + snapshot.getName() + " is no longer active",
            CommandResultCode.SNAPSHOT_NOT_ACTIVE);
        return null;
      }
      return snapshot;
    } catch (IOException e) {
      LOG.error("Exception when getting the {} snapshot {} from OM service {}",
          snapshotDescription, snapshotName, command.getSourceOmServiceId(), e);
      handleIOExceptionAndUpdateCommandStatus(e, command, context);
      return null;
    }
  }

  // TODO(BR): Remove duplication with OmSnapshotManager#getSnapshotPrefix
  public static String getSnapshotPrefix(String snapshotName) {
    return OM_SNAPSHOT_INDICATOR + OM_KEY_PREFIX +
        snapshotName + OM_KEY_PREFIX;
  }

  private static int getIOBufferSize(long fileLength, int bufferSize) {
    if (bufferSize == 0) {
      // this is mainly for unit tests as init() will not be called in the unit tests
      bufferSize = IOUtils.DEFAULT_BUFFER_SIZE;
    }
    if (fileLength == 0) {
      // for empty file
      return bufferSize;
    } else {
      return fileLength < bufferSize ? (int) fileLength : bufferSize;
    }
  }

  private boolean handleIOExceptionAndUpdateCommandStatus(IOException e, JobworkerCommand<?> command,
      JobworkerStateContext context) {
    if (e instanceof OMException) {
      OMException omException = (OMException) e;
      CommandResultCode commandResultCode;
      switch (omException.getResult()) {
      case VOLUME_NOT_FOUND:
        commandResultCode = CommandResultCode.VOLUME_NOT_FOUND;
        break;
      case BUCKET_NOT_FOUND:
        commandResultCode = CommandResultCode.BUCKET_NOT_FOUND;
        break;
      case KEY_NOT_FOUND:
      case FILE_NOT_FOUND:
        commandResultCode = CommandResultCode.SNAPSHOT_NOT_FOUND;
        break;
      case PERMISSION_DENIED:
      case ACCESS_DENIED:
        commandResultCode = CommandResultCode.PERMISSION_DENIED;
        break;
      default:
        commandResultCode = CommandResultCode.UNEXPECTED_ERROR;
      }
      updateCommandStatus(context, command, CommandStatus.Status.FAILED,
          e.getMessage(), commandResultCode);
      return false;
    } else {
      updateCommandStatus(context, command, CommandStatus.Status.FAILED,
          e.getMessage(), CommandResultCode.OTHER_ERROR);
      return false;
    }
  }

  @Nullable
  private static CommandResultCode getCommandResultCode(IOException e) {
    if (e == null) {
      return null;
    }
    if (e instanceof OMException) {
      OMException omException = (OMException) e;
      return toCommandResultCode(omException.getResult(), omException.getMessage());
    }
    if (e.getCause() instanceof TimeoutException) {
      return CommandResultCode.IO_TIMEOUT;
    }
    return null;
  }

  private static CommandResultCode toCommandResultCode(ResultCodes resultCode, String message) {
    switch (resultCode) {
    case KEY_NOT_FOUND:
      if (StringUtils.isNotBlank(message) && message.contains("Generation mismatch")) {
        return CommandResultCode.KEY_GENERATION_MISMATCH;
      }
      return CommandResultCode.KEY_NOT_FOUND;
    case FILE_NOT_FOUND:
    case DIRECTORY_NOT_FOUND:
      return CommandResultCode.KEY_NOT_FOUND;
    case BUCKET_NOT_FOUND:
      return CommandResultCode.BUCKET_NOT_FOUND;
    case VOLUME_NOT_FOUND:
      return CommandResultCode.VOLUME_NOT_FOUND;
    case PERMISSION_DENIED:
    case ACCESS_DENIED:
      return CommandResultCode.PERMISSION_DENIED;
    case KEY_ALREADY_EXISTS:
      return CommandResultCode.KEY_ALREADY_EXISTS;
    case INVALID_KEY_NAME:
      return CommandResultCode.INVALID_KEY_NAME;
    case KEY_RENAME_ERROR:
      return CommandResultCode.KEY_RENAME_ERROR;
    case QUOTA_EXCEEDED:
      return CommandResultCode.QUOTA_EXCEEDED;
    default:
      return null;
    }
  }

  private CommandResultCode replicateKey(OzoneBucket sourceBucket, OzoneBucket targetBucket, String sourceKeyName,
      String targetKeyName) {
    try {
      // Idempotency check
      if (isKeyExistInTargetBucket(targetBucket, targetKeyName)) {
        LOG.debug("Target bucket {} key {} already exist, skipping key replication",
            targetBucket.getName(), targetKeyName);
        return CommandResultCode.SUCCESS;
      }
      OzoneKeyDetails sourceKeyDetails = sourceBucket.getKey(sourceKeyName);
      long copyLength = copyKey(sourceKeyDetails, targetBucket, targetKeyName);
      LOG.debug("Successfully replicated source key: {} to target key: {} with length: {} " +
              "from source bucket: {} to target bucket: {}, number of bytes copied: {}",
          sourceKeyName, targetKeyName, sourceKeyDetails.getDataSize(), sourceBucket.getName(),
          targetBucket.getName(), copyLength);
      return CommandResultCode.SUCCESS;
    } catch (IOException e) {
      CommandResultCode resultCode = getCommandResultCode(e);
      LOG.warn("Failed to replicate source key: {} to target key: {} " +
              "from source bucket: {} to target bucket: {}", sourceKeyName, targetKeyName,
          sourceBucket.getName(), targetBucket.getName(), e);
      return resultCode != null ? resultCode : CommandResultCode.OTHER_ERROR;
    }
  }

  /**
   * Copy the source key data, metadata and tags to the target key.
   * The target key is only committed if all the source key data has been copied.
   * Other key attributes (e.g. owner, ACLs, creation and modification time) are not preserved.
   */
  private long copyKey(OzoneKeyDetails sourceKeyDetails, OzoneBucket targetBucket, String targetKeyName)
      throws IOException {
    long sourceKeyLen = sourceKeyDetails.getDataSize();
    AtomicLong copyLength = new AtomicLong();
    try (OzoneInputStream sourceInputStream = sourceKeyDetails.getContent();
         OzoneOutputStream destOutputStream = targetBucket.createKey(targetKeyName, sourceKeyLen,
             sourceKeyDetails.getReplicationConfig(), sourceKeyDetails.getMetadata(), sourceKeyDetails.getTags())) {
      // Do not commit a partially copied key when the copy fails or the source key is shorter than expected
      destOutputStream.setPreCommits(Collections.singletonList(() -> {
        if (copyLength.get() != sourceKeyLen) {
          throw new IOException("Copied " + copyLength.get() + " bytes, expected " + sourceKeyLen +
              " bytes for target key " + targetKeyName);
        }
      }));
      copyLength.set(IOUtils.copyLarge(sourceInputStream, destOutputStream, 0, sourceKeyLen,
          new byte[getIOBufferSize(sourceKeyLen, bufferSize)]));
    }
    return copyLength.get();
  }

  private CommandResultCode renameKey(OzoneBucket targetBucket, String oldKeyName, String newKeyName) {
    try {
      // Idempotency check
      if (!isKeyExistInTargetBucket(targetBucket, oldKeyName) && isKeyExistInTargetBucket(targetBucket, newKeyName)) {
        LOG.debug("Target bucket {} source key {} does not exist and target key {} exists, " +
                "consider that the key was already renamed, skipping key rename", targetBucket.getName(),
            oldKeyName, newKeyName);
        return CommandResultCode.SUCCESS;
      }
      targetBucket.renameKey(oldKeyName, newKeyName);
      LOG.debug("Successfully rename key from {} to {} in target bucket {}", oldKeyName, newKeyName,
          targetBucket.getName());
      return CommandResultCode.SUCCESS;
    } catch (IOException e) {
      CommandResultCode resultCode = getCommandResultCode(e);
      LOG.warn("Failed to rename key from {} to {} in target bucket {}", oldKeyName, newKeyName,
          targetBucket.getName(), e);
      return resultCode != null ? resultCode : CommandResultCode.OTHER_ERROR;
    }
  }

  // TODO(BR): In the future, we can support only updating the key's metadata without reuploading
  //  the keys if the source and target key has the same data.
  //  Reuploading the keys will result in unnecessary data transfer to the target cluster DNs.
  //  The object IDs of the target key would also be changed due to the overwrites.
  //  However, this require us to handle the failure case where the key was inadvertently deleted
  private CommandResultCode modifyKey(OzoneBucket sourceBucket, OzoneBucket targetBucket, String sourceKeyName,
      String targetKeyName) {
    try {
      // SnapDiff also generates a MODIFY entry for ACL updates, but such entries cannot be skipped:
      // a key overwrite keeps the key creation time and object ID, the key data is not compared, and the
      // modification time is not preserved, so an overwrite with the same size, metadata and tags cannot be
      // distinguished from an ACL update.
      // TODO(BR): Skip ACL only updates once the key data (e.g. checksum) can be compared
      OzoneKeyDetails sourceKeyDetails = sourceBucket.getKey(sourceKeyName);
      long copyLength = copyKey(sourceKeyDetails, targetBucket, targetKeyName);
      LOG.debug("Successfully modified target key: {} based on source key: {} with length: {} " +
              "with source bucket: {} and target bucket: {}, number of bytes copied: {}",
          sourceKeyName, targetKeyName, sourceKeyDetails.getDataSize(), sourceBucket.getName(),
          targetBucket.getName(), copyLength);
      return CommandResultCode.SUCCESS;
    } catch (IOException e) {
      CommandResultCode resultCode = getCommandResultCode(e);
      LOG.warn("Failed to modify target key: {} based on source key: {} " +
              "with source bucket: {} and target bucket: {}", sourceKeyName, targetKeyName,
          sourceBucket.getName(), targetBucket.getName(), e);
      return resultCode != null ? resultCode : CommandResultCode.OTHER_ERROR;
    }
  }

  /**
   * Delete the keys in the target bucket.
   * @return the number of delete diffs that are successfully replicated.
   */
  private int deleteKeys(OzoneBucket targetBucket, Map<String, DiffReportEntryProto> deleteKeys,
      IncrementalReplicationResultsProto.Builder incrementalReplicationResults) throws IOException {
    Map<String, ErrorInfo> deleteResult = targetBucket.deleteKeys(new ArrayList<>(deleteKeys.keySet()), true);
    int failedDeleteCount = 0;
    for (Map.Entry<String, ErrorInfo> entry : deleteResult.entrySet()) {
      String failedKeyName = entry.getKey();
      IncrementalReplicationKeyResult.Builder result =
          IncrementalReplicationKeyResult.newBuilder().setDiffEntry(deleteKeys.get(failedKeyName));
      CommandResultCode commandResultCode;
      try {
        ErrorInfo errorInfo = entry.getValue();
        ResultCodes resultCode = ResultCodes.valueOf(errorInfo.getCode());
        if (resultCode.equals(ResultCodes.KEY_NOT_FOUND) || resultCode.equals(ResultCodes.FILE_NOT_FOUND)
            || resultCode.equals(ResultCodes.DIRECTORY_NOT_FOUND)) {
          // The key is already deleted in the target bucket, which is the expected outcome
          LOG.warn("Encountered KEY_NOT_FOUND when deleting key {} for bucket {}", failedKeyName,
              targetBucket.getName());
          continue;
        }
        commandResultCode = toCommandResultCode(resultCode, errorInfo.getMessage());
      } catch (Exception e) {
        LOG.error("Encountered uncaught exception when processing deleted failed key {} for bucket {}",
            failedKeyName, targetBucket.getName(), e);
        commandResultCode = null;
      }
      result.setResultCode(commandResultCode != null ? commandResultCode : CommandResultCode.OTHER_ERROR);
      incrementalReplicationResults.addFailedDiffs(result);
      failedDeleteCount++;
    }
    return deleteKeys.size() - failedDeleteCount;
  }

  private static DiffReportEntryProto toDiffReportEntryProto(DiffReportEntry diffReportEntry) {
    DiffTypeProto diffTypeProto = null;
    switch (diffReportEntry.getType()) {
    case CREATE:
      diffTypeProto = DiffTypeProto.CREATE;
      break;
    case MODIFY:
      diffTypeProto = DiffTypeProto.MODIFY;
      break;
    case DELETE:
      diffTypeProto = DiffTypeProto.DELETE;
      break;
    case RENAME:
      diffTypeProto = DiffTypeProto.RENAME;
      break;
    default:
      break;
    }
    DiffReportEntryProto.Builder builder = DiffReportEntryProto.newBuilder().setDiffType(diffTypeProto);
    if (diffReportEntry.getSourcePath() != null) {
      builder.setSourcePath(new String(diffReportEntry.getSourcePath(), UTF_8));
    }
    if (diffReportEntry.getTargetPath() != null) {
      builder.setTargetPath(new String(diffReportEntry.getTargetPath(), UTF_8));
    }
    return builder.build();
  }

  public static boolean isKeyDetailsSame(OzoneKey sourceKey, OzoneKey targetKey) {
    return isKeyDetailsSame(sourceKey, targetKey, true);
  }

  /**
   * Check whether the source key and target key are the same.
   * Note that ACLs, owner, creation and modification time are not compared because they are not
   * currently replicated.
   * @param sourceKey source key.
   * @param targetKey target key.
   * @param shouldCompareKeyName whether to check the key name.
   * @return true if the source and target key are the same, false otherwise.
   */
  public static boolean isKeyDetailsSame(OzoneKey sourceKey, OzoneKey targetKey, boolean shouldCompareKeyName) {
    Objects.requireNonNull(sourceKey);
    Objects.requireNonNull(targetKey);
    // If this is a directory, just check the ACLs
    if (!sourceKey.isFile() && !targetKey.isFile()) {
      // TODO(BR): Currently we assume all directory is equal, regardless of ACL
      //  this is because the ACLs of the source and target keys are most likely different
      //  (e.g. due to the parent DEFAULT ACLs, client default ACLs)
      //  in the future, if we need to support replicating ACLs exactly, then we can
      //  compare the directory ACLs as well
      return true;
    }

    // Excluded from the differences check
    // - Volume name: key can be replicated to a target bucket with different parent volume
    // - Bucket name: key can be replicated to a target bucket with different bucket name
    // - Key name: key name is compared only if requested, this is because the snapshot key name
    //             will have different name compared to the normalized target key name
    // - ACLs: ACLs of the source and target keys are most likely different, there is
    //         currently no support for replicating the key ACLs exactly
    // - Owner, creation and modification time: not preserved during the replication
    // TODO: In the future we can allow replications from source to target with different replication configs
    return sourceKey.isFile() == targetKey.isFile() &&
        (!shouldCompareKeyName || sourceKey.getName().equals(targetKey.getName())) &&
        sourceKey.getDataSize() == targetKey.getDataSize() &&
        sourceKey.getReplicationConfig().equals(targetKey.getReplicationConfig()) &&
        Objects.equals(sourceKey.getMetadata(), targetKey.getMetadata()) &&
        Objects.equals(sourceKey.getTags(), targetKey.getTags());
  }

  private boolean isKeyExistInTargetBucket(OzoneBucket targetBucket, String targetKeyName) throws IOException {
    try {
      targetBucket.headObject(targetKeyName);
      return true;
    } catch (IOException e) {
      if (e instanceof OMException &&
          ((OMException) e).getResult().equals(ResultCodes.KEY_NOT_FOUND)) {
        return false;
      }
      throw e;
    }
  }

  private boolean hasValidServiceIds(BucketReplicationTaskJobworkerCommand command,
      JobworkerStateContext context) {
    String sourceServiceId = command.getSourceOmServiceId();
    String targetServiceId = command.getTargetOMServiceId();

    if (!serviceIdList.contains(sourceServiceId) || !serviceIdList.contains(targetServiceId)) {
      updateCommandStatus(context, command, CommandStatus.Status.FAILED,
          "Unsupported source OM Service: " + sourceServiceId + " or target OM Service:" + targetServiceId,
          CommandResultCode.UNSUPPORTED_OM_SERVICE);
      LOG.error("Cannot get OzoneClient for source service {} or target service {}. Supported services: {}",
          sourceServiceId, targetServiceId, serviceIdList);
      return false;
    }
    return true;
  }

}
