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

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_REPORT_MAX_PAGE_SIZE;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_REPORT_MAX_PAGE_SIZE_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF_DEFAULT;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.isReplicationStageFinished;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.sendTaskUpdateRequest;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.submitRequest;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.waitFor;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.hdds.utils.TransactionInfo;
import org.apache.hadoop.hdds.utils.UniqueId;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientProvider;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.IncrementalReplicationTaskCommand;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationInstance;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo.SnapshotStatus;
import org.apache.hadoop.ozone.om.jobworker.command.OMJobworkerCommandManager;
import org.apache.hadoop.ozone.om.jobworker.loadbalancer.JobworkerLoadBalancer;
import org.apache.hadoop.ozone.om.jobworker.loadbalancer.RandomJobworkerLoadBalancer;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerInfo;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerNodeManager;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerNodeStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.IncrementalReplicationTask;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateType;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationInstanceRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.snapshot.ListSnapshotResponse;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.ClientId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Incremental replication task.
 * <p>
 * The incremental replication takes the snapshot diff between the snapshot left by the previous replication and a
 * new snapshot of the source bucket on the OM leader, splits the snapshot diff into tasks and persists them as
 * PENDING tasks. The pending tasks are then sent to the jobworkers as bucket replication task commands and
 * persisted as EXECUTING tasks.
 * <p>
 * The in-flight command state only lives in the memory of the OM leader. After an OM restart or a leader change,
 * the persisted EXECUTING tasks whose commands are not in flight on this OM are requeued so that they are
 * re-issued instead of waiting forever for a command status that will never come.
 */
public class IncrementalReplicationTaskImpl implements BucketReplicationTask {

  private static final Logger LOG = LoggerFactory.getLogger(IncrementalReplicationTaskImpl.class);

  private final OmBucketReplicationArgs bucketReplicationArgs;

  private final OzoneManager ozoneManager;
  private final BucketReplicationManager bucketReplicationManager;
  private final OzoneClientProvider ozoneClientProvider;

  private final long intervalMs;
  private final long delayMs;
  private final int snapdiffPageSize;
  private final int snapshotListCacheSize;
  private final long snapdiffCheckIntervalMs;
  private final long snapdiffCheckTimeoutMs;
  private final boolean snapshotForceFullDiff;
  private final boolean diffDisableNativeLibs;
  private final long taskExpireMs;
  private final int maxExecutingTasksCount;

  // TODO(BR): We might want to make this unique per replication task
  private final ClientId clientId = ClientId.randomId();
  private final AtomicLong callId = new AtomicLong(0);

  public IncrementalReplicationTaskImpl(OmBucketReplicationArgs bucketReplicationArgs, OzoneManager ozoneManager,
      BucketReplicationManager bucketReplicationManager) {
    this.bucketReplicationArgs = bucketReplicationArgs;
    this.ozoneManager = ozoneManager;
    this.bucketReplicationManager = bucketReplicationManager;
    this.ozoneClientProvider = ozoneManager.getOzoneClientProvider();

    ConfigurationSource conf = ozoneManager.getConfiguration();
    BucketReplicationConfiguration bucketReplicationConfiguration =
        conf.getObject(BucketReplicationConfiguration.class);

    this.intervalMs = bucketReplicationConfiguration.getIncrementalReplicationIntervalMs();
    this.delayMs = bucketReplicationConfiguration.getIncrementalReplicationNextDelayMs();
    this.snapshotListCacheSize = bucketReplicationConfiguration.getIncrementalReplicationSnapshotListCacheSize();

    int replicationSnapdiffPageSize = bucketReplicationConfiguration.getIncrementalReplicationSnapdiffPageSize();
    int snapdiffMaxPageSize = conf.getInt(OZONE_OM_SNAPSHOT_DIFF_REPORT_MAX_PAGE_SIZE,
        OZONE_OM_SNAPSHOT_DIFF_REPORT_MAX_PAGE_SIZE_DEFAULT);
    if (replicationSnapdiffPageSize > snapdiffMaxPageSize) {
      LOG.warn("The configured snapdiff page size {} is larger than the configured OM snapshot diff max " +
              "page size {}, using the max page size", replicationSnapdiffPageSize, snapdiffMaxPageSize);
      this.snapdiffPageSize = snapdiffMaxPageSize;
    } else {
      this.snapdiffPageSize = replicationSnapdiffPageSize;
    }

    this.snapdiffCheckIntervalMs = bucketReplicationConfiguration.getIncrementalReplicationSnapdiffCheckIntervalMs();
    this.snapdiffCheckTimeoutMs = bucketReplicationConfiguration.getIncrementalReplicationSnapdiffCheckTimeoutMs();

    this.snapshotForceFullDiff = conf.getBoolean(OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF,
        OZONE_OM_SNAPSHOT_FORCE_FULL_DIFF_DEFAULT);
    this.diffDisableNativeLibs = conf.getBoolean(OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS,
        OZONE_OM_SNAPSHOT_DIFF_DISABLE_NATIVE_LIBS_DEFAULT);

    this.taskExpireMs = bucketReplicationConfiguration.getIncrementalReplicationTaskExpireMs();
    this.maxExecutingTasksCount = bucketReplicationConfiguration.getIncrementalReplicationMaxExecutingTasksCount();
  }

  @Override
  public BucketReplicationStage getReplicationStage() {
    return BucketReplicationStage.INCREMENTAL_REPLICATION;
  }

  @Override
  public BucketReplicationStage getNextReplicationStage() {
    // TODO(BR): Once live replication is supported, we can transition to live replication
    //  when certain criteria are met, such as
    //  - The Ratis logs between the snapshot's last log and the last applied index have not yet been purged
    //  - The difference between the snapshot's log index and the last applied index is not too large
    //  - The number of keys replicated for the last incremental replication are not too large
    return BucketReplicationStage.INCREMENTAL_REPLICATION;
  }

  @Override
  public void preExecute() throws Exception {
    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    if (bucketReplicationInfo.getIncrementalReplicationInstance() != null) {
      // If previous incrementalReplicationInstance exists, this means we are resuming
      // an ongoing incremental replication instance from OM restarts, leader change, etc
      LOG.info("Bucket replication {} already setup the incremental replication, skip the preExecute phase",
          bucketReplicationInfo.getId());
      return;
    }

    OmIncrementalReplicationInstance incrementalReplicationInstance =
        setupIncrementalReplication(bucketReplicationInfo);
    setIncrementalReplicationInstance(incrementalReplicationInstance);

    // TODO(BR): If the execution is interrupted here, the bucket replication instance is committed,
    //  but the pending tasks are not sent, which might cause the next replication task to think
    //  that the bucket instance is done although it hasn't even started.
    //  Possible solutions
    //  - We commit the incremental replication and task together
    //  - We add another sub-status to the incremental replication instance (e.g. PENDING, BOOTSTRAPPED, etc)

    List<IncrementalReplicationSplit> incrementalReplicationSplits = getIncrementalReplicationSplits(
        bucketReplicationInfo, incrementalReplicationInstance);

    // TODO(BR): In the future, we might need to break down the pending tasks creation to multiple requests
    //  to reduce memory overhead. However, we will lose the atomicity of Ratis transaction and
    //  it might cause only partial pending tasks are uploaded. We might need to have more tracking
    //  tasks to check what is the last pending task key
    // TODO(BR): Calculate and limit the request based on Ratis byte limit (see HDDS-13213)
    List<TaskUpdateEntry> pendingTasks = generateInitialPendingTasks(incrementalReplicationSplits);
    sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
        bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.PENDING, pendingTasks,
        ResultCodes.INCREMENTAL_REPLICATION_FAILS);
  }

  @Override
  public void execute() throws Exception {
    // TODO(BR): Record the time duration
    while (true) {
      if (Thread.currentThread().isInterrupted()) {
        LOG.info("IncrementalReplication for {} has been interrupted or stopped", bucketReplicationArgs);
        throw new InterruptedException("Incremental replication is interrupted");
      }

      JobworkerNodeManager jobworkerNodeManager = ozoneManager.getJobworkerNodemanager();
      OMJobworkerCommandManager omJobworkerCommandManager = ozoneManager.getOMJobworkerCommandManager();
      if (jobworkerNodeManager == null || omJobworkerCommandManager == null) {
        LOG.warn("OM jobworker has been disabled while executing incremental replication task {}, skipping iteration",
            bucketReplicationArgs);
        Thread.currentThread().interrupt();
        throw new InterruptedException("Incremental replication is interrupted since jobworker has been disabled");
      }

      if (doExecute(jobworkerNodeManager, omJobworkerCommandManager)) {
        LOG.info("IncrementalReplication for {} has finished", bucketReplicationArgs);
        return;
      }

      Thread.sleep(intervalMs);
    }
  }

  /**
   * Main execution logic for incremental replication.
   * @return true if all tasks have been successfully executed.
   */
  @VisibleForTesting
  public boolean doExecute(JobworkerNodeManager jobworkerNodeManager,
      OMJobworkerCommandManager omJobworkerCommandManager) throws Exception {
    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);

    if (isReplicationStageFinished(bucketReplicationManager, getReplicationStage(), bucketReplicationInfo.getId())) {
      LOG.info("Incremental replication for bucket replication {} is complete", bucketReplicationInfo.getId());
      return true;
    }

    // Requeue the executing tasks whose command status will never be reported or has not been reported
    // for a long time. This can happen due to the following reasons
    // - Jobworker is stuck or running the command for a long time (the task has expired)
    // - Jobworker is restarted and lose the commands (commands might or might not be executed)
    // - OM is restarted or the OM leader has changed. The in-flight commands only live in the memory of the
    //   OM leader that sent them, so the commands are not in flight on the current OM leader anymore
    // - The command status was reported, but the task update failed
    List<OmIncrementalReplicationTask> allExecutingTasks =
        bucketReplicationManager.listIncrementalReplicationTasks(bucketReplicationInfo.getId(),
            TaskStatus.EXECUTING.name(), Integer.MAX_VALUE);
    List<OmIncrementalReplicationTask> expiredExecutingTasks = new ArrayList<>();
    List<OmIncrementalReplicationTask> notInFlightExecutingTasks = new ArrayList<>();
    List<OmIncrementalReplicationTask> activeExecutingTasks = new ArrayList<>();
    long now = Time.now();
    for (OmIncrementalReplicationTask executingTask : allExecutingTasks) {
      long timeSinceLastUpdate = now - executingTask.getModificationTime();
      if (timeSinceLastUpdate > taskExpireMs) {
        LOG.warn("Incremental replication {} task {} has expired ({}ms since last update), the task will be " +
            "requeued for execution", bucketReplicationInfo.getId(), executingTask, timeSinceLastUpdate);
        expiredExecutingTasks.add(executingTask);
      } else if (!omJobworkerCommandManager.isCommandInFlight(
          OMJobworkerCommandProto.Type.bucketReplicationTaskCommand, executingTask.getCommandId())) {
        notInFlightExecutingTasks.add(executingTask);
      } else {
        LOG.debug("Incremental replication {} executing task {} is still not expired ({}ms since last update)",
             bucketReplicationInfo.getId(), executingTask, timeSinceLastUpdate);
        activeExecutingTasks.add(executingTask);
      }
    }
    // Abandon the in-flight commands of the expired tasks, they will be resent with new command IDs
    omJobworkerCommandManager.cleanupCommandsById(OMJobworkerCommandProto.Type.bucketReplicationTaskCommand,
        expiredExecutingTasks.stream().map(OmIncrementalReplicationTask::getCommandId).collect(Collectors.toList()));
    List<OmIncrementalReplicationTask> tasksToRequeue = new ArrayList<>(expiredExecutingTasks);
    tasksToRequeue.addAll(getStillExecutingTasks(bucketReplicationInfo, notInFlightExecutingTasks));
    requeueTasks(bucketReplicationInfo, tasksToRequeue);

    // Ensure that the number of executing tasks are limited
    if (activeExecutingTasks.size() >= maxExecutingTasksCount) {
      LOG.info("The number of executing incremental replication task for bucket replication {} ({}) exceeded the " +
          "max executing task count {}, skip this iteration", bucketReplicationInfo.getId(),
          activeExecutingTasks.size(), maxExecutingTasksCount);
      return false;
    }

    List<OmIncrementalReplicationTask> pendingTasks =
        bucketReplicationManager.listIncrementalReplicationTasks(bucketReplicationInfo.getId(),
            TaskStatus.PENDING.name(), maxExecutingTasksCount - activeExecutingTasks.size());

    List<JobworkerInfo> availableJobworkers = jobworkerNodeManager.getJobworkers(
        JobworkerNodeStatus.inServiceHealthy());
    if (pendingTasks.isEmpty()) {
      LOG.debug("There are no pending incremental replication tasks for bucket replication {}",
          bucketReplicationInfo.getId());
    } else if (availableJobworkers.isEmpty()) {
      LOG.warn("There are no available jobworkers to be assign incremental replication tasks " +
          "for bucket replication {}, will retry in the next iteration", bucketReplicationInfo.getId());
    } else {
      // TODO(BR): Make the load balancer configurable
      JobworkerLoadBalancer loadBalancer = new RandomJobworkerLoadBalancer(availableJobworkers);
      List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();
      for (OmIncrementalReplicationTask pendingTask : pendingTasks) {
        Optional<UUID> chosenJobworkerUuid = loadBalancer.select();
        if (!chosenJobworkerUuid.isPresent()) {
          LOG.warn("Unable to find an available jobworker for bucket replication {} pending task {}, " +
              "will retry in the next iteration", bucketReplicationInfo.getId(), pendingTask.getTaskId());
          break;
        }

        // TODO(BR): Unlike batch replication (which only consists of PUTs), incremental replication might not be
        //  idempotent for some operations (e.g. RENAME, MODIFY, DELETE). This can cause task failures. We need
        //  to handle these cases.
        BucketReplicationTaskCommand bucketReplicationTaskCommand = getBucketReplicationTaskCommand(
            bucketReplicationInfo, pendingTask);

        long commandId;
        try {
          commandId = omJobworkerCommandManager.sendCommand(chosenJobworkerUuid.get(), bucketReplicationTaskCommand);
        } catch (IOException e) {
          // This can happen if this OM is not the ready leader anymore
          LOG.warn("Unable to send incremental replication task {} command for bucket replication {}, " +
              "will retry in the next iteration", pendingTask.getTaskId(), bucketReplicationInfo.getId(), e);
          break;
        }

        IncrementalReplicationTask executingTask = pendingTask.toBuilder()
            .setJobworkerId(chosenJobworkerUuid.get())
            .setCommandId(commandId)
            .setModificationTime(Time.now())
            .build().getProtobuf();

        TaskUpdateEntry taskUpdateEntry = TaskUpdateEntry.newBuilder()
            .setIncrementalReplicationTask(executingTask)
            .build();
        taskUpdateEntries.add(taskUpdateEntry);
      }

      if (!taskUpdateEntries.isEmpty()) {
        sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
            bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.EXECUTING, taskUpdateEntries,
            ResultCodes.INCREMENTAL_REPLICATION_FAILS);
        LOG.info("{} tasks for incremental replication {} are updated to EXECUTING",
            taskUpdateEntries.size(), bucketReplicationInfo.getId());
      }
    }
    return false;
  }

  @Override
  public void postExecute() throws Exception {
    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    if (bucketReplicationInfo.getIncrementalReplicationInstance() != null) {
      // Delete the older snapshot
      OzoneClient sourceClient = ozoneClientProvider.getOzoneClient(ozoneManager.getOMServiceId());
      sourceClient.getObjectStore().deleteSnapshot(bucketReplicationInfo.getVolumeName(),
          bucketReplicationInfo.getBucketName(),
          bucketReplicationInfo.getIncrementalReplicationInstance().getFromSnapshot());
      // Remove the incremental replication instance so the next incremental replication instance
      // reinitialize a new one. TODO(BR): We might use status instead to check.
      setIncrementalReplicationInstance(null);
    }
    // Since the live replication is not supported yet, the replication stage will stay
    // as incremental replication indefinitely. In the future, we need to transition to
    // live replication.
    // TODO(BR): We might need to clean all the tasks
  }

  @Override
  public long getNextExecuteDelayMs() {
    return delayMs;
  }

  private OmIncrementalReplicationInstance setupIncrementalReplication(
      OmBucketReplicationInfo bucketReplicationInfo) throws Exception {
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(
        bucketReplicationInfo.getTargetServiceId(),
        bucketReplicationInfo.getTargetVolumeName(),
        bucketReplicationInfo.getTargetBucketName());

    LOG.info("Incremental replication will list snapshots with base snapshot name {}", baseSnapshotName);

    Iterator<SnapshotInfo> snapshotIterator = new SnapshotIterator(ozoneManager,
        bucketReplicationInfo.getVolumeName(),
        bucketReplicationInfo.getBucketName(),
        baseSnapshotName, snapshotListCacheSize);

    List<SnapshotInfo> sourceBucketSnapshots = new ArrayList<>();
    while (snapshotIterator.hasNext()) {
      SnapshotInfo next = snapshotIterator.next();
      // Only get the active snapshot
      if (next.getSnapshotStatus().equals(SnapshotStatus.SNAPSHOT_ACTIVE)) {
        sourceBucketSnapshots.add(next);
      }
    }

    // Sort the snapshots by the transaction index of the snapshot creation
    sourceBucketSnapshots.sort(Comparator.comparingLong(IncrementalReplicationTaskImpl::getCreateTransactionIndex));

    final SnapshotInfo fromSnapshot;
    final SnapshotInfo toSnapshot;
    if (sourceBucketSnapshots.isEmpty()) {
      throw new OMException("Cannot start incremental snapshot since there are no existing bucket snapshot",
          ResultCodes.INCREMENTAL_REPLICATION_FAILS);
    } else if (sourceBucketSnapshots.size() == 1) {
      // This should mean that initial batch replication has just finished and left the snapshot
      // In this case, we create a new snapshot and take the snapdiff
      fromSnapshot = sourceBucketSnapshots.get(0);
      // TODO(BR): Instead of using timestamp, we might support to use incrementing counter, but this requires
      //  persisting the last used counter
      String snapshotName = baseSnapshotName + "-" + Time.now();
      LOG.info("Creating snapshot {} for incremental bucket replication {}", snapshotName,
          bucketReplicationInfo.getId());
      OzoneClient sourceClient = ozoneClientProvider.getOzoneClient(ozoneManager.getOMServiceId());
      sourceClient.getObjectStore().createSnapshot(bucketReplicationArgs.getVolumeName(),
          bucketReplicationArgs.getBucketName(), snapshotName);

      // The snapshot is created through the OM leader (this OM), so it should be visible locally immediately
      toSnapshot = ozoneManager.getSnapshotInfo(bucketReplicationInfo.getVolumeName(),
          bucketReplicationInfo.getBucketName(), snapshotName);
      if (toSnapshot.getSnapshotStatus().equals(SnapshotStatus.SNAPSHOT_DELETED)) {
        throw new OMException("The source snapshot " + snapshotName + " for incremental bucket replication " +
            bucketReplicationInfo.getId() + " was unexpectedly deleted", ResultCodes.INCREMENTAL_REPLICATION_FAILS);
      }
    } else if (sourceBucketSnapshots.size() == 2) {
      fromSnapshot = sourceBucketSnapshots.get(0);
      toSnapshot = sourceBucketSnapshots.get(1);
    } else {
      throw new OMException("Cannot start incremental replication since there are more " +
          "than two existing bucket snapshots with base snapshot name " + baseSnapshotName,
          ResultCodes.INCREMENTAL_REPLICATION_FAILS);
    }

    LOG.info("Incremental replication {} will use source bucket {}, previous snapshot {}, " +
            "current snapshot {}", bucketReplicationInfo.getId(), bucketReplicationInfo.getBucketName(),
        fromSnapshot.getName(), toSnapshot.getName());
    return OmIncrementalReplicationInstance.newBuilder()
        .setFromSnapshot(fromSnapshot.getName())
        .setToSnapshot(toSnapshot.getName())
        .setStartTime(Time.now())
        .build();
  }

  private static long getCreateTransactionIndex(SnapshotInfo snapshotInfo) {
    try {
      return TransactionInfo.fromByteString(snapshotInfo.getCreateTransactionInfo()).getTransactionIndex();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Commit the incremental replication instance, or remove it if the instance is null.
   */
  private void setIncrementalReplicationInstance(OmIncrementalReplicationInstance incrementalReplicationInstance)
      throws Exception {
    SetBucketReplicationInstanceRequest.Builder request = SetBucketReplicationInstanceRequest.newBuilder()
        .setBucketReplicationArgs(bucketReplicationArgs.toProtobuf())
        .setReplicationStage(getReplicationStage().toProto());
    if (incrementalReplicationInstance != null) {
      request.setIncrementalReplicationInstance(incrementalReplicationInstance.getProtobuf());
    }
    String operation = incrementalReplicationInstance != null ? "commit" : "remove";

    OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.SetBucketReplicationInstance)
        .setSetBucketReplicationInstanceRequest(request)
        .setClientId(clientId.toString())
        .build();

    OMResponse omResponse = submitRequest(ozoneManager, omRequest, clientId, callId.incrementAndGet());
    if (omResponse == null) {
      throw new OMException("No response when trying to " + operation + " the incremental replication instance " +
          "for bucket replication args " + bucketReplicationArgs, ResultCodes.INCREMENTAL_REPLICATION_FAILS);
    }

    if (omResponse.getSuccess()) {
      LOG.info("Successfully {} the incremental replication instance for bucket replication args {}",
          operation, bucketReplicationArgs);
    } else {
      throw new OMException("Failed to " + operation + " the incremental replication instance for bucket " +
          "replication args " + bucketReplicationArgs, ResultCodes.INCREMENTAL_REPLICATION_FAILS);
    }
  }

  private List<IncrementalReplicationSplit> getIncrementalReplicationSplits(
      OmBucketReplicationInfo bucketReplicationInfo, OmIncrementalReplicationInstance incrementalReplicationInstance)
      throws Exception {
    final String volumeName = bucketReplicationInfo.getVolumeName();
    final String bucketName = bucketReplicationInfo.getBucketName();
    final String fromSnapshot = incrementalReplicationInstance.getFromSnapshot();
    final String toSnapshot = incrementalReplicationInstance.getToSnapshot();

    // Take the snapshot diff between the two snapshots on this OM.
    // We should always try to disable the full diff and use nativeDiff by default
    ozoneManager.submitSnapshotDiff(volumeName, bucketName, fromSnapshot, toSnapshot, false, false);
    // Placeholder to hold the last snapdiff response to get the wait time
    final SnapshotDiffResponse[] response = {null};
    SnapshotDiffResponse snapshotDiffResponse = waitFor(() -> {
      response[0] = ozoneManager.snapshotDiff(volumeName, bucketName, fromSnapshot, toSnapshot, null,
          snapdiffPageSize);
      switch (response[0].getJobStatus()) {
      case DONE:
        return response[0];
      case QUEUED:
      case IN_PROGRESS:
        // Keep checking until timeout
        return null;
      case NOT_FOUND:
      case REJECTED:
        // The job has not been submitted (e.g. it was cleaned up or rejected since the snapdiff executor
        // is full), submit it again and keep checking until timeout
        ozoneManager.submitSnapshotDiff(volumeName, bucketName, fromSnapshot, toSnapshot, false, false);
        return null;
      case CANCELLED:
      case FAILED:
        throw new OMException("Failed snapshot diff between " + fromSnapshot + " and " + toSnapshot +
            " with job status " + response[0].getJobStatus() + ", reason: " + response[0].getReason(),
            ResultCodes.INCREMENTAL_REPLICATION_FAILS);
      default:
        throw new OMException("Unexpected snapshot diff response job status " +
            response[0].getJobStatus().name(), ResultCodes.INCREMENTAL_REPLICATION_FAILS);
      }
    }, () -> (response[0] != null && response[0].getWaitTimeInMs() > 0) ? response[0].getWaitTimeInMs() :
        snapdiffCheckIntervalMs, () -> snapdiffCheckTimeoutMs,
        "Timeout waiting for Ozone snapshot diff between " + fromSnapshot + " and " + toSnapshot +
            " to be completed");

    // TODO(BR): There is a specific ordering in snapdiff entries. If a snapdiff contains both modify
    //  and rename, need to modify first and then rename. We need to ensure that the modify and rename
    //  are within the same split (i.e. will be assigned to a single jobworker).
    //  Also we need to check other possible dependencies (create and delete, rename and delete etc).
    // TODO(BR): Support size-based split similar to batch replication. This might be more complex
    //  since there are multiple diff types. We might need to create a new DiffEntryIterator.
    // TODO(BR): Support excluding trash (or this can be handled in jobworker)
    List<IncrementalReplicationSplit> incrementalReplicationSplits = new ArrayList<>();
    String pageToken = null;
    while (!snapshotDiffResponse.getSnapshotDiffReport().getDiffList().isEmpty()) {
      LOG.debug("Bucket replication {}, current snapdiff page {} with continuation token {}",
          bucketReplicationInfo.getId(), snapshotDiffResponse.getSnapshotDiffReport().getDiffList(), pageToken);

      // Each split is a single snapdiff page, identified by the token used to get the page
      incrementalReplicationSplits.add(new IncrementalReplicationSplit(pageToken,
          snapshotDiffResponse.getSnapshotDiffReport().getDiffList().size()));

      // The token is null for the last page
      pageToken = snapshotDiffResponse.getSnapshotDiffReport().getToken();
      if (StringUtils.isEmpty(pageToken)) {
        break;
      }

      // Get the next page
      snapshotDiffResponse = ozoneManager.snapshotDiff(volumeName, bucketName, fromSnapshot, toSnapshot,
          pageToken, snapdiffPageSize);
      if (snapshotDiffResponse.getJobStatus() != SnapshotDiffResponse.JobStatus.DONE) {
        // This means the snapdiff job was modified (e.g. cleaned up), which should not happen
        throw new OMException("Unexpected snapshot diff response job status " +
            snapshotDiffResponse.getJobStatus().name(), ResultCodes.INCREMENTAL_REPLICATION_FAILS);
      }
    }

    LOG.info("Incremental replication {} split the snapdiff between {} and {} into {} splits",
        bucketReplicationInfo.getId(), fromSnapshot, toSnapshot, incrementalReplicationSplits.size());

    return incrementalReplicationSplits;
  }

  private List<TaskUpdateEntry> generateInitialPendingTasks(
      List<IncrementalReplicationSplit> incrementalReplicationSplits) {
    List<TaskUpdateEntry> taskUpdateEntries = new ArrayList<>();
    long now = Time.now();
    for (IncrementalReplicationSplit split : incrementalReplicationSplits) {
      // We don't assign the jobworker at this point since the pending tasks might not be
      // processed quickly enough and the assigned jobworker might already be stale / dead
      IncrementalReplicationTask incrementalReplicationTask = IncrementalReplicationTask.newBuilder()
          .setTaskId(UniqueId.next())
          .setDiffToken(split.getToken() != null ? split.getToken() : "")
          .setNumOfEntries(split.getNumOfEntries())
          .setModificationTime(now)
          .build();
      TaskUpdateEntry taskUpdateEntry = TaskUpdateEntry.newBuilder()
          .setIncrementalReplicationTask(incrementalReplicationTask)
          .build();
      taskUpdateEntries.add(taskUpdateEntry);
    }
    return taskUpdateEntries;
  }

  private BucketReplicationTaskCommand getBucketReplicationTaskCommand(
      OmBucketReplicationInfo omBucketReplicationInfo, OmIncrementalReplicationTask incrementalReplicationTask) {
    OmIncrementalReplicationInstance incrementalReplicationInstance =
        omBucketReplicationInfo.getIncrementalReplicationInstance();

    IncrementalReplicationTaskCommand incrementalReplicationTaskCommand =
        new IncrementalReplicationTaskCommand.Builder()
            .setFromSnapshot(incrementalReplicationInstance.getFromSnapshot())
            .setToSnapshot(incrementalReplicationInstance.getToSnapshot())
            .setToken(incrementalReplicationTask.getDiffToken())
            .setPageSize(incrementalReplicationTask.getNumOfEntries())
            .setForceFullDiff(snapshotForceFullDiff)
            .setDisableNativeDiff(diffDisableNativeLibs)
            .setRetryDiffs(incrementalReplicationTask.getRetryDiffs())
            .build();

    return new BucketReplicationTaskCommand.Builder()
        .setTaskId(incrementalReplicationTask.getTaskId())
        .setReplicationId(omBucketReplicationInfo.getId())
        .setSourceOmServiceId(ozoneManager.getOMServiceId())
        .setSourceVolume(omBucketReplicationInfo.getVolumeName())
        .setSourceBucket(omBucketReplicationInfo.getBucketName())
        .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStage(omBucketReplicationInfo.getBucketReplicationStage())
        .setIncrementalReplicationTaskCommand(incrementalReplicationTaskCommand)
        .setRetryCount(incrementalReplicationTask.getRetryTimes())
        .build();
  }

  /**
   * The executing tasks which commands are not in flight might have been updated after they were listed
   * (e.g. the command status was reported and the task was updated before the command was removed from the
   * in-flight commands). Only return the tasks that are still executing with the same command.
   */
  private List<OmIncrementalReplicationTask> getStillExecutingTasks(OmBucketReplicationInfo bucketReplicationInfo,
      List<OmIncrementalReplicationTask> executingTasks) throws IOException {
    if (executingTasks.isEmpty()) {
      return Collections.emptyList();
    }
    Map<Long, Long> currentCommandIds = bucketReplicationManager.listIncrementalReplicationTasks(
        bucketReplicationInfo.getId(), TaskStatus.EXECUTING.name(), Integer.MAX_VALUE).stream()
        .collect(Collectors.toMap(OmIncrementalReplicationTask::getTaskId, OmIncrementalReplicationTask::getCommandId));
    List<OmIncrementalReplicationTask> stillExecutingTasks = new ArrayList<>();
    for (OmIncrementalReplicationTask executingTask : executingTasks) {
      Long currentCommandId = currentCommandIds.get(executingTask.getTaskId());
      if (currentCommandId != null && currentCommandId == executingTask.getCommandId()) {
        LOG.warn("Incremental replication {} executing task {} command is not in flight, the task will be " +
            "requeued for execution", bucketReplicationInfo.getId(), executingTask);
        stillExecutingTasks.add(executingTask);
      }
    }
    return stillExecutingTasks;
  }

  private void requeueTasks(OmBucketReplicationInfo bucketReplicationInfo,
      List<OmIncrementalReplicationTask> executingTasks) throws Exception {
    // Currently retrying requeued tasks do not increment the retry count since the task
    // might not be executed yet
    if (executingTasks.isEmpty()) {
      return;
    }
    List<TaskUpdateEntry> taskUpdateEntries = executingTasks.stream()
        .map(executingTask -> TaskUpdateEntry.newBuilder()
            .setIncrementalReplicationTask(executingTask.getProtobuf())
            .build())
        .collect(Collectors.toList());
    sendTaskUpdateRequest(ozoneManager, clientId, callId.incrementAndGet(),
        bucketReplicationArgs, bucketReplicationInfo, TaskUpdateType.RETRY, taskUpdateEntries,
        ResultCodes.INCREMENTAL_REPLICATION_FAILS);
    LOG.debug("Requeued tasks for bucket replication {}: {} ", bucketReplicationInfo.getId(), executingTasks);
  }

  private static class IncrementalReplicationSplit {
    private final String token;
    private final int numOfEntries;

    IncrementalReplicationSplit(String token, int numOfEntries) {
      this.token = token;
      this.numOfEntries = numOfEntries;
    }

    public String getToken() {
      return token;
    }

    public int getNumOfEntries() {
      return numOfEntries;
    }
  }

  /**
   * An Iterator to iterate over {@link SnapshotInfo} list from the current OM.
   */
  private static final class SnapshotIterator implements Iterator<SnapshotInfo> {

    private final OzoneManager ozoneManager;
    private final String volumeName;
    private final String bucketName;
    private final String snapshotPrefix;
    private final int snapshotListCacheSize;
    private String lastSnapshot = null;
    private Iterator<SnapshotInfo> currentIterator;

    SnapshotIterator(OzoneManager ozoneManager, String volumeName, String bucketName, String snapshotPrefix,
        int snapshotListCacheSize) throws IOException {
      this.ozoneManager = ozoneManager;
      this.volumeName = volumeName;
      this.bucketName = bucketName;
      this.snapshotPrefix = snapshotPrefix;
      this.snapshotListCacheSize = snapshotListCacheSize;
      getNextListOfSnapshots(null);
    }

    @Override
    public boolean hasNext() {
      if (!currentIterator.hasNext() && StringUtils.isNotEmpty(lastSnapshot)) {
        try {
          // fetch the next page if lastSnapshot is not null.
          getNextListOfSnapshots(lastSnapshot);
        } catch (IOException e) {
          throw new RuntimeException("Error retrieving next batch of list results", e);
        }
      }
      return currentIterator.hasNext();
    }

    @Override
    public SnapshotInfo next() {
      if (hasNext()) {
        return currentIterator.next();
      }
      throw new NoSuchElementException();
    }

    private void getNextListOfSnapshots(String startSnapshot) throws IOException {
      ListSnapshotResponse response =
          ozoneManager.listSnapshot(volumeName, bucketName, snapshotPrefix, startSnapshot, snapshotListCacheSize);
      currentIterator = response.getSnapshotInfos().iterator();
      lastSnapshot = response.getLastSnapshot();
    }
  }
}
