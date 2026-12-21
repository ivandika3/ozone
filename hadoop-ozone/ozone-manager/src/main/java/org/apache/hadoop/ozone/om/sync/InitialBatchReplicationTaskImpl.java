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

package org.apache.hadoop.ozone.om.sync;

import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.isReplicationStageFinished;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.sendTaskUpdateRequest;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.submitRequest;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.updateReplicationStage;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.hdds.utils.UniqueId;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientProvider;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.InitialBatchReplicationTaskCommand;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmInitialBatchReplicationInstance;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo.SnapshotStatus;
import org.apache.hadoop.ozone.om.jobworker.command.OMJobworkerCommandManager;
import org.apache.hadoop.ozone.om.jobworker.loadbalancer.JobworkerLoadBalancer;
import org.apache.hadoop.ozone.om.jobworker.loadbalancer.RandomJobworkerLoadBalancer;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerInfo;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerNodeManager;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerNodeStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BatchReplicationTask;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateType;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationInstanceRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.ClientId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Initial batch replication task.
 * <p>
 * The initial batch replication creates a snapshot of the source bucket on the OM leader, splits the snapshot
 * keys into tasks and persists them as PENDING tasks. The pending tasks are then sent to the jobworkers as
 * bucket replication task commands and persisted as EXECUTING tasks.
 * <p>
 * The in-flight command state only lives in the memory of the OM leader. After an OM restart or a leader change,
 * the persisted EXECUTING tasks whose commands are not in flight on this OM are requeued so that they are
 * re-issued instead of waiting forever for a command status that will never come.
 */
public class InitialBatchReplicationTaskImpl implements BucketReplicationTask {

  private static final Logger LOG = LoggerFactory.getLogger(InitialBatchReplicationTaskImpl.class);

  private final OmBucketReplicationArgs bucketReplicationArgs;

  private final OzoneManager ozoneManager;
  private final BucketReplicationManager bucketReplicationManager;
  private final OzoneClientProvider ozoneClientProvider;

  private final long maxSplitSize;
  private final int maxSplitEntries;
  private final int listCacheSize;
  private final long intervalMs;
  private final long taskExpireMs;
  private final int maxExecutingTasksCount;

  // TODO(BR): We might want to make this unique per replication task
  private final ClientId clientId = ClientId.randomId();
  private final AtomicLong callId = new AtomicLong(0);

  public InitialBatchReplicationTaskImpl(OmBucketReplicationArgs bucketReplicationArgs, OzoneManager ozoneManager,
      BucketReplicationManager bucketReplicationManager) {
    this.bucketReplicationArgs = bucketReplicationArgs;
    this.ozoneManager = ozoneManager;
    this.bucketReplicationManager = bucketReplicationManager;
    this.ozoneClientProvider = ozoneManager.getOzoneClientProvider();

    ConfigurationSource conf = ozoneManager.getConfiguration();
    BucketReplicationConfiguration bucketReplicationConfiguration =
        conf.getObject(BucketReplicationConfiguration.class);

    this.maxSplitSize = bucketReplicationConfiguration.getBatchReplicationSplitMaxSize();
    this.maxSplitEntries = bucketReplicationConfiguration.getBatchReplicationSplitMaxEntries();
    this.listCacheSize = bucketReplicationConfiguration.getBatchReplicationSnapshotListCacheSize();
    this.intervalMs = bucketReplicationConfiguration.getBatchReplicationIntervalMs();
    this.taskExpireMs = bucketReplicationConfiguration.getBatchReplicationTaskExpireMs();
    this.maxExecutingTasksCount = bucketReplicationConfiguration.getBatchReplicationMaxExecutingTasksCount();
  }

  @Override
  public BucketReplicationStage getReplicationStage() {
    return BucketReplicationStage.BATCH_REPLICATION;
  }

  @Override
  public BucketReplicationStage getNextReplicationStage() {
    return BucketReplicationStage.INCREMENTAL_REPLICATION;
  }

  @Override
  public void preExecute() throws Exception {
    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    if (bucketReplicationInfo.getInitialBatchReplicationInstance() != null) {
      // If previous initialBatchReplicationInstance exists, this means we are resuming
      // an ongoing initial batch replication from OM restarts, leader change, etc
      LOG.info("Bucket replication {} already setup the batch replication, skip the preExecute phase",
          bucketReplicationInfo.getId());
      return;
    }

    OmInitialBatchReplicationInstance initialBatchReplicationInstance = setupInitialBatchReplication();
    commitInitialBatchReplicationInstance(initialBatchReplicationInstance);

    // TODO(BR): If the execution is interrupted here, the bucket replication instance is committed,
    //  but the pending tasks are not sent, which might cause the next replication task to think
    //  that the bucket instance is done although it hasn't even started.
    //  Possible solutions
    //  - We commit the initial batch replication and task together
    //  - We add another sub-status to the initial batch replication instance (e.g. PENDING, BOOTSTRAPPED, etc)

    List<BatchReplicationSplit> batchReplicationSplits = getBatchReplicationSplits(
        bucketReplicationInfo, initialBatchReplicationInstance);

    // TODO(BR): In the future, we might need to break down the pending tasks creation to multiple requests
    //  to reduce memory overhead. However, we will lose the atomicity of Ratis transaction and
    //  it might cause only partial pending tasks are uploaded. We might need to have more tracking
    //  tasks to check what is the last pending task key
    // TODO(BR): Calculate and limit the request based on Ratis byte limit (see HDDS-13213)
    List<TaskUpdateEntry> pendingTasks = generateInitialPendingTasks(batchReplicationSplits);
    sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
        bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.PENDING, pendingTasks,
        ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
  }

  @Override
  public void execute() throws Exception {
    // TODO(BR): Record the time duration
    while (true) {
      if (Thread.currentThread().isInterrupted()) {
        LOG.info("InitialBatchReplication for {} has been interrupted or stopped", bucketReplicationArgs);
        throw new InterruptedException("Batch replication is interrupted");
      }

      JobworkerNodeManager jobworkerNodeManager = ozoneManager.getJobworkerNodemanager();
      OMJobworkerCommandManager omJobworkerCommandManager = ozoneManager.getOMJobworkerCommandManager();
      if (jobworkerNodeManager == null || omJobworkerCommandManager == null) {
        LOG.warn("OM jobworker has been disabled while executing batch replication task {}, skipping iteration",
            bucketReplicationArgs);
        Thread.currentThread().interrupt();
        throw new InterruptedException("Batch replication is interrupted since jobworker has been disabled");
      }

      if (doExecute(jobworkerNodeManager, omJobworkerCommandManager)) {
        LOG.info("InitialBatchReplication for {} has finished", bucketReplicationArgs);
        return;
      }

      Thread.sleep(intervalMs);
    }
  }

  /**
   * Main execution logic for initial batch replication.
   * @return true if all tasks have been successfully executed.
   */
  @VisibleForTesting
  public boolean doExecute(JobworkerNodeManager jobworkerNodeManager,
      OMJobworkerCommandManager omJobworkerCommandManager) throws Exception {
    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);

    // If there are no more outstanding tasks, we can conclude that the batch replication
    // is finished, and we can continue to the next replication stage.
    if (isReplicationStageFinished(bucketReplicationManager, getReplicationStage(), bucketReplicationInfo.getId())) {
      LOG.info("Initial batch replication for bucket replication {} is complete", bucketReplicationInfo.getId());
      return true;
    }

    // Requeue the executing tasks whose command status will never be reported or has not been reported
    // for a long time. This can happen due to the following reasons
    // - Jobworker is stuck or running the command for a long time (the task has expired)
    // - Jobworker is restarted and lose the commands (commands might or might not be executed)
    // - OM is restarted or the OM leader has changed. The in-flight commands only live in the memory of the
    //   OM leader that sent them, so the commands are not in flight on the current OM leader anymore
    // - The command status was reported, but the task update failed
    List<OmBatchReplicationTask> allExecutingTasks =
        bucketReplicationManager.listBatchReplicationTasks(bucketReplicationInfo.getId(),
            TaskStatus.EXECUTING.name(), Integer.MAX_VALUE);
    List<OmBatchReplicationTask> expiredExecutingTasks = new ArrayList<>();
    List<OmBatchReplicationTask> notInFlightExecutingTasks = new ArrayList<>();
    List<OmBatchReplicationTask> activeExecutingTasks = new ArrayList<>();
    long now = Time.now();
    for (OmBatchReplicationTask executingTask : allExecutingTasks) {
      long timeSinceLastUpdate = now - executingTask.getModificationTime();
      if (timeSinceLastUpdate > taskExpireMs) {
        LOG.warn("Batch replication {} executing task {} has expired ({}ms since last update), the task will be " +
            "requeued for execution", bucketReplicationInfo.getId(), executingTask, timeSinceLastUpdate);
        expiredExecutingTasks.add(executingTask);
      } else if (!omJobworkerCommandManager.isCommandInFlight(
          OMJobworkerCommandProto.Type.bucketReplicationTaskCommand, executingTask.getCommandId())) {
        notInFlightExecutingTasks.add(executingTask);
      } else {
        LOG.debug("Batch replication {} executing task {} is still not expired ({}ms since last update)",
            bucketReplicationInfo.getId(), executingTask, timeSinceLastUpdate);
        activeExecutingTasks.add(executingTask);
      }
    }
    // Abandon the in-flight commands of the expired tasks, they will be resent with new command IDs
    omJobworkerCommandManager.cleanupCommandsById(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand,
        expiredExecutingTasks.stream().map(OmBatchReplicationTask::getCommandId).collect(Collectors.toList()));
    List<OmBatchReplicationTask> tasksToRequeue = new ArrayList<>(expiredExecutingTasks);
    tasksToRequeue.addAll(getStillExecutingTasks(bucketReplicationInfo, notInFlightExecutingTasks));
    requeueTasks(bucketReplicationInfo, tasksToRequeue);

    // Ensure that the number of executing tasks are limited
    if (activeExecutingTasks.size() >= maxExecutingTasksCount) {
      LOG.info("The number of executing batch replication task for bucket replication {} ({}) exceeded the " +
          "max executing task count {}, skip this iteration", bucketReplicationInfo.getId(),
          activeExecutingTasks.size(), maxExecutingTasksCount);
      return false;
    }

    List<OmBatchReplicationTask> pendingTasks =
        bucketReplicationManager.listBatchReplicationTasks(bucketReplicationInfo.getId(),
            TaskStatus.PENDING.name(), maxExecutingTasksCount - activeExecutingTasks.size());

    List<JobworkerInfo> availableJobworkers = jobworkerNodeManager.getJobworkers(
        JobworkerNodeStatus.inServiceHealthy());
    if (pendingTasks.isEmpty()) {
      LOG.debug("There are no pending batch replication tasks for bucket replication {}",
          bucketReplicationInfo.getId());
    } else if (availableJobworkers.isEmpty()) {
      LOG.warn("There are no available jobworkers to be assign batch replication tasks " +
          "for bucket replication {} will retry in the next iteration", bucketReplicationInfo.getId());
    } else {
      // TODO(BR): Make the load balancer configurable
      JobworkerLoadBalancer loadBalancer = new RandomJobworkerLoadBalancer(availableJobworkers);
      List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();
      for (OmBatchReplicationTask pendingTask : pendingTasks) {
        Optional<UUID> chosenJobworkerUuid = loadBalancer.select();
        if (!chosenJobworkerUuid.isPresent()) {
          LOG.warn("Unable to find an available jobworker for bucket replication {} pending task {}, " +
              "will retry in the next iteration", bucketReplicationInfo.getId(), pendingTask.getTaskId());
          break;
        }

        BucketReplicationTaskCommand bucketReplicationTaskCommand = getBucketReplicationTaskCommand(
            bucketReplicationInfo, pendingTask);

        long commandId;
        try {
          commandId = omJobworkerCommandManager.sendCommand(chosenJobworkerUuid.get(), bucketReplicationTaskCommand);
        } catch (IOException e) {
          // This can happen if this OM is not the ready leader anymore
          LOG.warn("Unable to send batch replication task {} command for bucket replication {}, " +
              "will retry in the next iteration", pendingTask.getTaskId(), bucketReplicationInfo.getId(), e);
          break;
        }

        BatchReplicationTask executingTask = pendingTask.toBuilder()
            .setJobworkerId(chosenJobworkerUuid.get())
            .setCommandId(commandId)
            .setModificationTime(Time.now())
            .build().getProtobuf();

        TaskUpdateEntry taskUpdateEntry = TaskUpdateEntry.newBuilder()
            .setBatchReplicationTask(executingTask)
            .build();
        taskUpdateEntries.add(taskUpdateEntry);
      }

      if (!taskUpdateEntries.isEmpty()) {
        // Commit the tasks to the task table
        // TODO(BR): If the OM is down before this, it might be possible that the commands are sent to the
        //  jobworker, but not recorded. This will cause the same commands to be resent. Although, this might
        //  be fine since batch replication is idempotent.
        sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
            bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.EXECUTING, taskUpdateEntries,
            ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
        LOG.info("{} tasks for batch replication {} are updated to EXECUTING",
            taskUpdateEntries.size(), bucketReplicationInfo.getId());
      }
    }
    return false;
  }

  @Override
  public void postExecute() throws Exception {
    updateReplicationStage(ozoneManager, clientId, callId.incrementAndGet(), bucketReplicationArgs,
        getReplicationStage(), getNextReplicationStage(), ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
    // TODO(BR): We might need to clean all the tasks first
  }

  private OmInitialBatchReplicationInstance setupInitialBatchReplication() throws Exception {
    // Create snapshot on the source bucket. If there is already a snapshot, batch replication will fail since
    // there might be an ongoing replication
    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());

    OzoneClient sourceClient = ozoneClientProvider.getOzoneClient(ozoneManager.getOMServiceId());
    sourceClient.getProxy().createSnapshot(bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(), snapshotName);

    // The snapshot is created through the OM leader (this OM), so it should be visible locally immediately
    SnapshotInfo sourceSnapshot = ozoneManager.getSnapshotInfo(
        bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(), snapshotName);
    if (sourceSnapshot.getSnapshotStatus().equals(SnapshotStatus.SNAPSHOT_DELETED)) {
      throw new OMException("The source snapshot " + snapshotName + " for bucket replication " +
          bucketReplicationArgs + " was unexpectedly deleted", ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
    }

    return OmInitialBatchReplicationInstance.newBuilder()
        .setSnapshotName(snapshotName)
        .setStartTime(Time.now())
        .build();
  }

  private void commitInitialBatchReplicationInstance(OmInitialBatchReplicationInstance initialBatchReplicationInstance)
      throws Exception {
    SetBucketReplicationInstanceRequest request =
        SetBucketReplicationInstanceRequest.newBuilder()
            .setBucketReplicationArgs(bucketReplicationArgs.toProtobuf())
            .setReplicationStage(getReplicationStage().toProto())
            .setInitialBatchReplicationInstance(initialBatchReplicationInstance.getProtobuf())
            .build();

    OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.SetBucketReplicationInstance)
        .setSetBucketReplicationInstanceRequest(request)
        .setClientId(clientId.toString())
        .build();

    OMResponse omResponse = submitRequest(ozoneManager, omRequest, clientId, callId.incrementAndGet());
    if (omResponse == null) {
      throw new OMException("No response when committing the batch replication instance for " +
          "bucket replication args " + bucketReplicationArgs, ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
    }

    if (omResponse.getSuccess()) {
      LOG.info("Successfully commit the initial batch replication instance for bucket replication args {}",
          bucketReplicationArgs);
    } else {
      throw new OMException("Failed to commit initial batch replication instance for bucket replication args "
          + bucketReplicationArgs, ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
    }
  }

  private List<BatchReplicationSplit> getBatchReplicationSplits(OmBucketReplicationInfo omBucketReplicationInfo,
      OmInitialBatchReplicationInstance initialBatchReplicationInstance) throws Exception {
    // List all the snapshot keys locally and batch them into a fixed size split based on the configuration
    // TODO(BR): An alternative strategy would be to divide the keys equally among all the available jobworkers
    //  However, if the bucket is small, the network & memory overhead might outweigh the parallelism benefits
    final String snapshotKeyPrefix =
        OmSnapshotManager.getSnapshotPrefix(initialBatchReplicationInstance.getSnapshotName());
    // TODO(BR): In the future, it is better to use a direct RocksDB Snapshot DB iterator
    //  to prevent multiple iterator seeks
    KeyIterator snapshotKeyIterator = new KeyIterator(omBucketReplicationInfo.getVolumeName(),
        omBucketReplicationInfo.getBucketName(), snapshotKeyPrefix);

    // TODO(BR): We also need to watch out for memory overhead for large buckets
    List<BatchReplicationSplit> batchReplicationSplits = new ArrayList<>();
    long currentSplitSize = 0;
    int currentSplitEntries = 0;
    String lastStartKey = "";
    while (snapshotKeyIterator.hasNext()) {
      BucketReplicationUtils.throwExceptionIfThreadInterrupted("Initial batch replication is interrupted " +
          "while it's listing the keys");
      OmKeyInfo next = snapshotKeyIterator.next();

      // Do not create an empty split if a single key is already larger than the max split size
      if (currentSplitEntries > 0 &&
          (currentSplitSize + next.getDataSize() >= maxSplitSize || currentSplitEntries >= maxSplitEntries)) {
        BatchReplicationSplit split = new BatchReplicationSplit(lastStartKey, currentSplitEntries);
        batchReplicationSplits.add(split);
        // The next split will start from the current key
        lastStartKey = next.getKeyName();
        currentSplitSize = 0;
        currentSplitEntries = 0;
      }
      currentSplitSize += next.getDataSize();
      currentSplitEntries++;
    }

    // Last iteration
    if (currentSplitEntries > 0) {
      BatchReplicationSplit split = new BatchReplicationSplit(lastStartKey, currentSplitEntries);
      batchReplicationSplits.add(split);
    }

    LOG.info("Batch replication {} split the snapshot {} into {} splits",
        omBucketReplicationInfo.getId(), initialBatchReplicationInstance.getSnapshotName(),
        batchReplicationSplits.size());

    return batchReplicationSplits;
  }

  private List<TaskUpdateEntry> generateInitialPendingTasks(List<BatchReplicationSplit> batchReplicationSplits) {
    List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();
    long now = Time.now();
    for (BatchReplicationSplit split : batchReplicationSplits) {
      // We don't assign the jobworker at this preExecute since the pending tasks might not be
      // processed quickly enough and the assigned jobworker might already be stale / dead
      BatchReplicationTask batchReplicationTask = BatchReplicationTask.newBuilder()
          .setTaskId(UniqueId.next())
          .setStartKey(split.getStartKey())
          .setNumOfEntries(split.getNumOfEntries())
          .setModificationTime(now)
          .build();
      TaskUpdateEntry taskUpdateEntry = TaskUpdateEntry.newBuilder()
          .setBatchReplicationTask(batchReplicationTask)
          .build();
      taskUpdateEntries.add(taskUpdateEntry);
    }
    return taskUpdateEntries;
  }

  private BucketReplicationTaskCommand getBucketReplicationTaskCommand(
      OmBucketReplicationInfo omBucketReplicationInfo, OmBatchReplicationTask batchReplicationTask) {
    OmInitialBatchReplicationInstance initialBatchReplicationInstance =
        omBucketReplicationInfo.getInitialBatchReplicationInstance();
    final String snapshotKeyPrefix = OmSnapshotManager.getSnapshotPrefix(
        initialBatchReplicationInstance.getSnapshotName());
    InitialBatchReplicationTaskCommand batchReplicationTaskCommand = new InitialBatchReplicationTaskCommand.Builder()
        .setSourceSnapshot(initialBatchReplicationInstance.getSnapshotName())
        .setSnapshotKeyPrefix(snapshotKeyPrefix)
        .setStartKey(batchReplicationTask.getStartKey())
        .setNumOfEntries(batchReplicationTask.getNumOfEntries())
        .setRetryKeys(batchReplicationTask.getRetryKeys())
        .build();

    return new BucketReplicationTaskCommand.Builder()
        .setTaskId(batchReplicationTask.getTaskId())
        .setReplicationId(omBucketReplicationInfo.getId())
        .setSourceOmServiceId(ozoneManager.getOMServiceId())
        .setSourceVolume(omBucketReplicationInfo.getVolumeName())
        .setSourceBucket(omBucketReplicationInfo.getBucketName())
        .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStage(omBucketReplicationInfo.getBucketReplicationStage())
        .setInitialBatchReplicationTaskCommand(batchReplicationTaskCommand)
        .setRetryCount(batchReplicationTask.getRetryTimes())
        .build();
  }

  /**
   * The executing tasks which commands are not in flight might have been updated after they were listed
   * (e.g. the command status was reported and the task was updated before the command was removed from the
   * in-flight commands). Only return the tasks that are still executing with the same command.
   */
  private List<OmBatchReplicationTask> getStillExecutingTasks(OmBucketReplicationInfo bucketReplicationInfo,
      List<OmBatchReplicationTask> executingTasks) throws IOException {
    if (executingTasks.isEmpty()) {
      return Collections.emptyList();
    }
    Map<Long, Long> currentCommandIds = bucketReplicationManager.listBatchReplicationTasks(
        bucketReplicationInfo.getId(), TaskStatus.EXECUTING.name(), Integer.MAX_VALUE).stream()
        .collect(Collectors.toMap(OmBatchReplicationTask::getTaskId, OmBatchReplicationTask::getCommandId));
    List<OmBatchReplicationTask> stillExecutingTasks = new ArrayList<>();
    for (OmBatchReplicationTask executingTask : executingTasks) {
      Long currentCommandId = currentCommandIds.get(executingTask.getTaskId());
      if (currentCommandId != null && currentCommandId == executingTask.getCommandId()) {
        LOG.warn("Batch replication {} executing task {} command is not in flight, the task will be requeued " +
            "for execution", bucketReplicationInfo.getId(), executingTask);
        stillExecutingTasks.add(executingTask);
      }
    }
    return stillExecutingTasks;
  }

  private void requeueTasks(OmBucketReplicationInfo bucketReplicationInfo,
      List<OmBatchReplicationTask> executingTasks) throws Exception {
    // TODO(BR): Currently retrying requeued tasks do not increment the retry count since the task
    //  might not be executed yet. Consider this in the future.
    if (executingTasks.isEmpty()) {
      return;
    }
    List<TaskUpdateEntry> taskUpdateEntries = executingTasks.stream()
        .map(executingTask -> TaskUpdateEntry.newBuilder()
            .setBatchReplicationTask(executingTask.getProtobuf())
            .build())
        .collect(Collectors.toList());
    sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
        bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.RETRY, taskUpdateEntries,
        ResultCodes.INITIAL_BATCH_REPLICATION_FAILS);
    LOG.debug("Requeued tasks for bucket replication {}: {}", bucketReplicationInfo.getId(), executingTasks);
  }

  private static class BatchReplicationSplit {
    private final String startKey;
    private final int numOfEntries;

    BatchReplicationSplit(String startKey, int numOfEntries) {
      this.startKey = startKey;
      this.numOfEntries = numOfEntries;
    }

    public String getStartKey() {
      return startKey;
    }

    public int getNumOfEntries() {
      return numOfEntries;
    }
  }

  /**
   * A helper class that facilitates walking through keys of a bucket with a key prefix.
   * TODO(BR): We can support using table iterator directly to reduce memory
   *   overhead since unlike normal keys, the snapshot keys should all be
   *   in the DB (not in the cache).
   */
  private class KeyIterator implements Iterator<OmKeyInfo> {

    private final String volumeName;
    private final String bucketName;
    private final String keyPrefix;
    private Iterator<OmKeyInfo> currentIterator;
    private OmKeyInfo currentValue;

    /**
     * Creates an Iterator to iterate over all keys in the bucket that match the key prefix.
     */
    KeyIterator(String volumeName, String bucketName, String keyPrefix) throws IOException {
      this.volumeName = volumeName;
      this.bucketName = bucketName;
      this.keyPrefix = keyPrefix;
      this.currentValue = null;
      this.currentIterator = getNextListOfKeys(null).iterator();
    }

    @Override
    public boolean hasNext() {
      if (!currentIterator.hasNext() && currentValue != null) {
        try {
          currentIterator = getNextListOfKeys(currentValue.getKeyName()).iterator();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return currentIterator.hasNext();
    }

    @Override
    public OmKeyInfo next() {
      if (hasNext()) {
        currentValue = currentIterator.next();
        return currentValue;
      }
      throw new NoSuchElementException();
    }

    private List<OmKeyInfo> getNextListOfKeys(String prevKey) throws IOException {
      return ozoneManager.listKeys(volumeName, bucketName, prevKey, keyPrefix, listCacheSize).getKeys();
    }
  }
}
