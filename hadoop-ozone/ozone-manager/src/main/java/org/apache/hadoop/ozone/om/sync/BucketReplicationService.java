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

import static org.apache.hadoop.ozone.om.sync.BucketReplicationUtils.hasOutstandingTasks;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.utils.BackgroundService;
import org.apache.hadoop.hdds.utils.BackgroundTask;
import org.apache.hadoop.hdds.utils.BackgroundTaskQueue;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult.EmptyTaskResult;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientUtils;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStatusRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.snapshot.ListSnapshotResponse;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.ClientId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This is the background service that will schedule the bucket replication tasks.
 * It scans the bucket replication table periodically and handles the lifecycle
 * of bucket replication tasks based on the current the replication status, which
 * can be updated either by the user (e.g. pause, resume, stop, start) or
 * the bucket replication task command response.
 */
public class BucketReplicationService extends BackgroundService {
  private static final Logger LOG =
      LoggerFactory.getLogger(BucketReplicationService.class);

  private static final int BUCKET_REPLICATION_SERVICE_POOL_SIZE = 1;

  private final OzoneManager ozoneManager;
  private final BucketReplicationManager bucketReplicationManager;
  private final AtomicLong runCount;
  private final AtomicBoolean suspended;

  private final ClientId clientId = ClientId.randomId();
  private final AtomicLong callId = new AtomicLong(0);

  // Bucket replication ID -> Bucket replication coordinator
  private final Map<String, BucketReplicationCoordinator> coordinatorMap = new HashMap<>();

  private volatile BucketReplicationServiceTask currentTask = null;

  public BucketReplicationService(long interval, TimeUnit unit, long timeout,
      OzoneManager ozoneManager, BucketReplicationManager bucketReplicationManager) {
    super("BucketReplicationService", interval, unit, BUCKET_REPLICATION_SERVICE_POOL_SIZE, timeout);
    this.ozoneManager = ozoneManager;
    this.bucketReplicationManager = bucketReplicationManager;
    this.runCount = new AtomicLong(0);
    this.suspended = new AtomicBoolean(false);
  }

  @Override
  public BackgroundTaskQueue getTasks() {
    BackgroundTaskQueue queue = new BackgroundTaskQueue();
    queue.add(new BucketReplicationServiceTask());
    return queue;
  }

  @Override
  public void shutdown() {
    if (currentTask != null) {
      // Interrupt the current active task
      // to speed up the shutdown of BucketReplicationService
      LOG.info("Interrupting current running BucketReplicationServiceTask");
      currentTask.interrupt(Thread.currentThread());
      currentTask = null;
    }
    super.shutdown();
  }

  /**
   * Returns the number of times this Background service has run.
   *
   * @return Long, run count.
   */
  @VisibleForTesting
  public long getRunCount() {
    return runCount.get();
  }

  /**
   * Suspend the service (for testing).
   */
  @VisibleForTesting
  public void suspend() {
    suspended.set(true);
  }

  /**
   * Resume the service if suspended (for testing).
   */
  @VisibleForTesting
  public void resume() {
    suspended.set(false);
  }

  @VisibleForTesting
  public Map<String, BucketReplicationCoordinator> getCoordinatorMap() {
    return coordinatorMap;
  }

  private class BucketReplicationServiceTask implements BackgroundTask {

    private volatile boolean isRunning = false;
    private volatile Thread runningThread = null;

    BucketReplicationServiceTask() {
    }

    @Override
    public int getPriority() {
      return 0;
    }

    /**
     * Interrupt the running BucketReplicationServiceTask.
     * The running thread cannot be the same as calling thread.
     * @param callingThread calling thread.
     */
    public void interrupt(Thread callingThread) {
      // We need to interrupt the current thread since validateSourceAndTargetBuckets might block
      // for a long time if target cluster is down / unreachable due to restart / shutdown.
      // TODO(BR): Revisit this logic to ensure that the current thread is not the calling thread
      if (isRunning && (runningThread != null && !runningThread.equals(callingThread))) {
        LOG.debug("Interrupt the running BucketReplicationServiceTask");
        runningThread.interrupt();
      }
    }

    @Override
    public BackgroundTaskResult call() throws Exception {
      currentTask = this;
      isRunning = true;
      runningThread = Thread.currentThread();
      try {
        return runService();
      } finally {
        currentTask = null;
        isRunning = false;
        runningThread = null;
      }
    }

    private BackgroundTaskResult runService() throws Exception {
      BackgroundTaskResult result = EmptyTaskResult.newResult();
      if (!shouldRun()) {
        LOG.debug("Current OM should not run, return the sent result");
        stopAllCoordinators("OM is not a leader");
        return result;
      }

      runCount.incrementAndGet();
      // TODO(BR): There might need some kind of wait (10 - 20s or the max command expiration time)
      //  so that the system can stabilize in the situation where there are a lot of
      //  leader elections to prevent multiple concurrent replication service running from different OMs

      // TODO(BR): Measure the duration of the processing
      Iterator<Map.Entry<CacheKey<String>, CacheValue<OmBucketReplicationInfo>>> iterator =
          ozoneManager.getMetadataManager().getBucketReplicationInfoTable().cacheIterator();

      while (iterator.hasNext()) {
        if (!shouldRun()) {
          LOG.warn("Current OM should not run, return the sent result");
          stopAllCoordinators("OM is not leader");
          return result;
        }
        Map.Entry<CacheKey<String>, CacheValue<OmBucketReplicationInfo>> entry = iterator.next();
        OmBucketReplicationInfo bucketReplicationInfo = entry.getValue().getCacheValue();
        if (bucketReplicationInfo == null) {
          // The bucket replication has been deleted
          continue;
        }

        switch (bucketReplicationInfo.getBucketReplicationStatus()) {
        case RUNNING:
          handleRunningBucketReplication(bucketReplicationInfo);
          break;
        case STARTING:
          handleStartingBucketReplication(bucketReplicationInfo);
          break;
        case STOPPING:
          handleStoppingBucketReplication(bucketReplicationInfo);
          break;
        case STOPPED:
          handleStoppedBucketReplication(bucketReplicationInfo);
          break;
        case FAILING:
          handleFailingBucketReplication(bucketReplicationInfo);
          break;
        case FAILED:
          handleFailedBucketReplication(bucketReplicationInfo);
          break;
        case PAUSING:
          handlePausingBucketReplication(bucketReplicationInfo);
          break;
        case RESUMING:
          handleResumingBucketReplication(bucketReplicationInfo);
          break;
        case PAUSED:
          handlePausedBucketReplication(bucketReplicationInfo);
          break;
        default:
          LOG.error("Skipped due to unknown status for bucket replication {}", bucketReplicationInfo);
        }
      }
      return result;
    }

    private void stopAllCoordinators(String reason) {
      for (Map.Entry<String, BucketReplicationCoordinator> coordinatorEntry : coordinatorMap.entrySet()) {
        BucketReplicationCoordinator coordinator = coordinatorEntry.getValue();
        if (coordinator.isReplicationTaskRunning()) {
          LOG.info("Stopping a running bucket replication coordinator for bucket replication {}, reason {}",
              coordinatorEntry.getKey(), reason);
          coordinatorEntry.getValue().stop();
        } else {
          LOG.debug("Stopping an already stopped coordinator for bucket replication {} from the current OM, " +
                  "do nothing, reason {}",
              coordinatorEntry.getKey(), reason);
        }
      }
    }

    private void handleStartingBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) {
      LOG.info("Handle starting bucket replication {}", bucketReplicationInfo.getId());
      try {
        validateStartingBucketReplication(bucketReplicationInfo);
      } catch (OMException e) {
        // We only mark a bucket replication as failed when there is a validation failure, not due to other reasons
        // such as OM leader not ready or network failure.
        // Admin needs to rectify the issue (e.g. cleaning up the target bucket, configure ACLs, recreate bucket)
        // and restart the bucket replication.
        LOG.error("Validation failure when trying to start bucket replication {}, mark the replication " +
            "as failing", bucketReplicationInfo.getId(), e);
        updateBucketReplicationStatus(bucketReplicationInfo, BucketReplicationStatus.FAILING);
        return;
      } catch (Exception e) {
        // We should not fail bucket replication if it's due to intermittent network failure
        // or interrupted exception due to shutdown
        if (shouldRun()) {
          LOG.warn("Encountered exception when trying to start a bucket replication {}, will retry at next run",
              bucketReplicationInfo.getId(), e);
        }
        return;
      }

      // Since validateStartingBucketReplication might block, the chance of leadership change is higher
      // and therefore we should check whether we should run before starting coordinators.
      if (!shouldRun()) {
        return;
      }

      startCoordinator(bucketReplicationInfo);
      // If the source and bucket validation succeed, we can update to RUNNING
      updateBucketReplicationStatus(bucketReplicationInfo, BucketReplicationStatus.RUNNING);
    }

    private void handleStoppingBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) throws IOException {
      LOG.info("Handle stopping bucket replication {}", bucketReplicationInfo.getId());

      // TODO(BR): Stop and remove the BucketReplicationInstance, do nothing if the BucketReplicationInstance
      //  has been removed
      stopCoordinator(bucketReplicationInfo);

      // Wait until there are no more executing commands before converting to stopped
      // TODO(BR): We might need to be actively send the stop commands to the JWs instead of waiting for the JWs to
      //  finish executing the commands, which might take a while
      // TODO(BR): We should also clean up other types of command (pending, failed) since we might need to
      //  restart the commands
      if (hasOutstandingExecutingTasks(bucketReplicationInfo)) {
        LOG.info("There are still executing replication commands for stopping bucket replication {}, " +
                "replication status {} remains unchanged", bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStatus());
        return;
      }

      LOG.info("There are no more executing replication commands for bucket replication {}, " +
              "transitioning replication status from {} to STOPPED", bucketReplicationInfo.getId(),
          bucketReplicationInfo.getBucketReplicationStatus());
      updateBucketReplicationStatus(bucketReplicationInfo, BucketReplicationStatus.STOPPED);
    }

    private void handleRunningBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) {
      LOG.debug("Handle running bucket replication {}", bucketReplicationInfo.getId());

      // We check whether there is an active bucket coordinator, create one if it does not exist
      // (e.g. if this current OM node was just promoted to a leader)
      startCoordinator(bucketReplicationInfo);
    }

    private void handleStoppedBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) throws IOException {
      LOG.info("Handle stopped bucket replication {}", bucketReplicationInfo.getId());
      // Ensure that the bucket replication instance and corresponding coordinator has been removed
      // TODO(BR): We need to decide when will a BucketReplicationInfo entry can be deleted
      // Check that all the associated coordinators have been stopped and there are no executing commands
      stopCoordinator(bucketReplicationInfo);

      if (hasOutstandingExecutingTasks(bucketReplicationInfo)) {
        LOG.warn("There are still executing replication commands for stopped bucket replication {}, " +
                "replication status {} which should have been handled before bucket replication is stopped",
            bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStatus());
      }
    }

    private void handleFailingBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) throws IOException {
      LOG.info("Handle failing bucket replication {}", bucketReplicationInfo.getId());

      // Check that all the associated coordinators have been stopped and there are no executing commands
      stopCoordinator(bucketReplicationInfo);

      // Wait until there are no more executing commands before converting to failed
      // TODO(BR): We might need to be actively send the stop commands to the JWs instead of waiting for the JWs to
      //  finish executing the commands, which might take a while
      // TODO(BR): We should also clean up other types of command (pending, failed commands) since we might need to
      //  restart the commands
      if (hasOutstandingExecutingTasks(bucketReplicationInfo)) {
        LOG.info("There are still executing replication commands for failing bucket replication {}, " +
                "replication status {} remains unchanged", bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStatus());
        return;
      }

      LOG.info("There are no more executing replication commands for bucket replication {}, " +
              "transitioning replication status from {} to FAILED", bucketReplicationInfo.getId(),
          bucketReplicationInfo.getBucketReplicationStatus());
      updateBucketReplicationStatus(bucketReplicationInfo, BucketReplicationStatus.FAILED);
    }

    private void handleFailedBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) throws IOException {
      LOG.info("Handle failed bucket replication {}", bucketReplicationInfo.getId());

      // Check that all the associated coordinators have been stopped and there are no executing commands
      stopCoordinator(bucketReplicationInfo);

      if (hasOutstandingExecutingTasks(bucketReplicationInfo)) {
        LOG.warn("There are still executing replication commands for failed bucket replication {}, " +
                "replication status {} which should have been handled before bucket replication is stopped",
            bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStatus());
      }
    }

    private void handlePausingBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) throws IOException {
      LOG.info("Handle pausing bucket replication {}", bucketReplicationInfo.getId());
      // Suspend the coordinator (might not need to remove the coordinator) and
      // update the status to PAUSED
      // Check that there are no EXECUTING commands (either they are done or failed), only after that
      // we can transition to PAUSED
      BucketReplicationCoordinator coordinator = coordinatorMap.get(bucketReplicationInfo.getId());
      if (coordinator == null) {
        LOG.warn("There is no coordinator detected to stop for pausing bucket replication {}, do nothing",
            bucketReplicationInfo.getId());
      } else if (!coordinator.isReplicationTaskRunning()) {
        LOG.info("The current bucket replication thread is already stopped for pausing bucket replication {}, " +
            "do nothing", bucketReplicationInfo.getId());
      } else {
        LOG.info("Stop the running bucket replication task for pausing bucket replication {}",
            bucketReplicationInfo.getId());
        // TODO(BR): We can make this non-blocking so that other bucket replications can be stopped in a timely manner
        coordinator.stop();
      }

      // TODO(BR): We might need to actively send the pause commands to the JWs instead of waiting for the JWs to
      //  finish executing the commands, which might take a while
      if (hasOutstandingExecutingTasks(bucketReplicationInfo)) {
        LOG.info("There are still executing replication commands for pausing bucket replication {}, " +
                "replication status {} remains unchanged", bucketReplicationInfo.getId(),
            bucketReplicationInfo.getBucketReplicationStatus());
        return;
      }

      LOG.info("There are no more executing replication commands for pausing bucket replication {}, " +
              "transitioning replication status from {} to PAUSED", bucketReplicationInfo.getId(),
          bucketReplicationInfo.getBucketReplicationStatus());
      updateBucketReplicationStatus(bucketReplicationInfo, BucketReplicationStatus.PAUSED);
    }

    private void handlePausedBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) {
      LOG.info("Handle paused bucket replication {}", bucketReplicationInfo.getId());
      // Ensure that the coordinator is paused and there are no executing commands and pending commands
    }

    private void handleResumingBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) {
      LOG.info("Handle resuming bucket replication {}", bucketReplicationInfo.getId());
      // TODO(BR): Implement the resume logic.
      try {
        updateBucketReplicationStatus(bucketReplicationInfo, BucketReplicationStatus.RUNNING);
      } catch (Exception e) {
        LOG.error("Encountered an exception when trying to resume a bucket replication, will retry at next run", e);
      }
    }

    private boolean shouldRun() {
      return !suspended.get() && ozoneManager.isLeaderReady() && ozoneManager.getOMJobworkerCommandManager() != null;
    }

    private void updateBucketReplicationStatus(OmBucketReplicationInfo omBucketReplicationInfo,
        BucketReplicationStatus newReplicationStatus) {
      BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
          .setVolumeName(omBucketReplicationInfo.getVolumeName())
          .setBucketName(omBucketReplicationInfo.getBucketName())
          .setTargetServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .build();
      SetBucketReplicationStatusRequest request =
          SetBucketReplicationStatusRequest.newBuilder()
              .setBucketReplicationArgs(bucketReplicationArgs)
              .setExpectedReplicationStatus(omBucketReplicationInfo.getBucketReplicationStatus().toProto())
              .setNewReplicationStatus(newReplicationStatus.toProto())
              .setModificationTime(Time.now())
              .build();

      OMRequest omRequest = OMRequest.newBuilder()
          .setCmdType(Type.SetBucketReplicationStatus)
          .setSetBucketReplicationStatusRequest(request)
          .setClientId(clientId.toString())
          .build();

      try {
        OMResponse omResponse =
            OzoneManagerRatisUtils.submitRequest(ozoneManager, omRequest, clientId, callId.incrementAndGet());
        if (omResponse == null) {
          LOG.warn("No response for request to update bucket replication status from {} to {} for bucket " +
                  "replication args {}, will retry at next run.",
              omBucketReplicationInfo.getBucketReplicationStatus(), newReplicationStatus, bucketReplicationArgs);
          return;
        }
        if (omResponse.getSuccess()) {
          LOG.info("Successfully updated the bucket replication status from {} to {} for bucket replication args {}",
              omBucketReplicationInfo.getBucketReplicationStatus(), newReplicationStatus, bucketReplicationArgs);
        } else {
          LOG.error("Failed update bucket replication status from {} to {} for bucket replication args {} with " +
                  "error message {} , will retry at next run.",
              omBucketReplicationInfo.getBucketReplicationStatus(), newReplicationStatus, bucketReplicationArgs,
              omResponse.getMessage());
        }
      } catch (ServiceException e) {
        LOG.error("Failed update bucket replication status from {} to {} for bucket replication args {}, " +
                "will retry at next run.",
            omBucketReplicationInfo.getBucketReplicationStatus(), newReplicationStatus, bucketReplicationArgs, e);
      }
    }
  }

  private void startCoordinator(OmBucketReplicationInfo bucketReplicationInfo) {
    BucketReplicationCoordinator coordinator = coordinatorMap.get(bucketReplicationInfo.getId());
    if (coordinator != null) {
      if (coordinator.isReplicationTaskRunning()) {
        LOG.debug("There is already a running coordinator for bucket replication {}, do nothing",
            bucketReplicationInfo.getId());
      } else {
        LOG.info("There is already a coordinator for bucket replication {}, try to start the coordinator",
            bucketReplicationInfo.getId());
        coordinator.start(bucketReplicationInfo);
      }
    } else {
      LOG.info("Creating a new bucket replication coordinator for bucket replication {}",
          bucketReplicationInfo.getId());
      coordinator = BucketReplicationCoordinator.create(ozoneManager, bucketReplicationInfo);
      coordinatorMap.put(bucketReplicationInfo.getId(), coordinator);
    }
  }

  private void stopCoordinator(OmBucketReplicationInfo bucketReplicationInfo) {
    BucketReplicationCoordinator coordinator = coordinatorMap.get(bucketReplicationInfo.getId());
    if (coordinator == null) {
      LOG.debug("There is no coordinator detected to stop for bucket replication {}, do nothing",
          bucketReplicationInfo.getId());
    } else {
      if (!coordinator.isReplicationTaskRunning()) {
        LOG.warn("The current bucket replication thread is already stopped for bucket replication {}, " +
            "remove the coordinator directly", bucketReplicationInfo.getId());
      } else {
        LOG.warn("Stop the running bucket replication task for bucket replication {}", bucketReplicationInfo.getId());
        coordinator.stop();
      }
      coordinatorMap.remove(bucketReplicationInfo.getId());
    }
  }

  private boolean hasOutstandingExecutingTasks(OmBucketReplicationInfo bucketReplicationInfo) throws IOException {
    return hasOutstandingTasks(bucketReplicationManager, bucketReplicationInfo.getId(),
        bucketReplicationInfo.getBucketReplicationStage(), ImmutableSet.of(TaskStatus.EXECUTING));
  }

  /**
   * These validations are the one that requires connecting to the target cluster and therefore
   * is not run during the initial bucket replication create request since it might block the
   * OM request Ratis processing.
   */
  private void validateStartingBucketReplication(OmBucketReplicationInfo bucketReplicationInfo) throws Exception {
    if (ozoneManager.getOMServiceId().equals(bucketReplicationInfo.getTargetServiceId()) &&
        bucketReplicationInfo.getVolumeName().equals(bucketReplicationInfo.getTargetVolumeName()) &&
        bucketReplicationInfo.getBucketName().equals(bucketReplicationInfo.getTargetBucketName())) {
      throw new OMException("Source bucket and target bucket refers to the same bucket",
          ResultCodes.TARGET_BUCKET_EXCEPTION);
    }
    OmBucketInfo sourceBucket = ozoneManager.getBucketInfo(bucketReplicationInfo.getVolumeName(),
        bucketReplicationInfo.getBucketName());
    OzoneClient targetClient = ozoneManager.getOzoneClientProvider().getOzoneClient(
        bucketReplicationInfo.getTargetServiceId());
    // Note: This might block during shutdown or if the target cluster is not available
    OzoneVolume targetVolume = targetClient.getObjectStore().getVolume(bucketReplicationInfo.getTargetVolumeName());
    OzoneBucket targetBucket = targetVolume.getBucket(bucketReplicationInfo.getTargetBucketName());
    targetBucket = OzoneClientUtils.resolveLinkBucket(targetBucket, targetClient.getObjectStore(), new HashSet<>());

    if (bucketReplicationInfo.getBucketReplicationStage() == BucketReplicationStage.LIVE_REPLICATION) {
      throw new OMException("The bucket replication " + bucketReplicationInfo.getId() +
          " stage " + bucketReplicationInfo.getBucketReplicationStage() +
          " is not supported", ResultCodes.NOT_SUPPORTED_OPERATION);
    }

    if (!targetBucket.isSourcePathExist()) {
      throw new OMException("The target bucket is a dangling bucket, please create the bucket " +
          "first", ResultCodes.BUCKET_NOT_FOUND);
    }

    if (!sourceBucket.getBucketLayout().equals(targetBucket.getBucketLayout())) {
      throw new OMException("Source bucket and target bucket layouts are mismatched , source bucket layout: " +
          sourceBucket.getBucketLayout() + ", target bucket layout: " + targetBucket.getBucketLayout() +
          ". Please ensure that the bucket layouts are the same", ResultCodes.TARGET_BUCKET_EXCEPTION);
    }

    if ((sourceBucket.getQuotaInBytes() == OzoneConsts.QUOTA_RESET &&
        targetBucket.getQuotaInBytes() != OzoneConsts.QUOTA_RESET) ||
        (sourceBucket.getQuotaInNamespace() == OzoneConsts.QUOTA_RESET &&
            targetBucket.getQuotaInNamespace() != OzoneConsts.QUOTA_RESET) ||
        (sourceBucket.getQuotaInBytes() > targetBucket.getQuotaInBytes() ||
            sourceBucket.getQuotaInNamespace() > targetBucket.getQuotaInNamespace())) {
      throw new OMException("Target bucket quota is less than the source bucket. " +
          "Please increase the quota of the target bucket", ResultCodes.QUOTA_ERROR);
    }

    // Target bucket cannot be empty
    if (targetBucket.getUsedBytes() != 0 || targetBucket.getUsedNamespace() != 0 ||
        targetBucket.listKeys("").hasNext()) {
      throw new OMException("The target bucket is not empty, " +
          "please remove all the existing objects", ResultCodes.BUCKET_NOT_EMPTY);
    }

    // Target bucket should not be writable except by Ozone admin
    // (Ozone ACL Model V2). This assumes that volume does not have ACLs as well.
    if (targetBucket.getAcls().stream().anyMatch(BucketReplicationUtils::containsWritableAcl)) {
      throw new OMException("Target bucket can be written by any non-admin user. " +
          "Please remove all the write permissions", ResultCodes.TARGET_BUCKET_EXCEPTION);
    }

    // Check that no snapshot exist in the source bucket
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(
        bucketReplicationInfo.getTargetServiceId(), targetBucket.getVolumeName(), targetBucket.getName());
    ListSnapshotResponse listSnapshotResponse = ozoneManager.listSnapshot(bucketReplicationInfo.getVolumeName(),
        bucketReplicationInfo.getBucketName(), baseSnapshotName, null, 1);

    if (!listSnapshotResponse.getSnapshotInfos().isEmpty()) {
      throw new OMException("Cannot start bucket replication since there is a leftover bucket snapshot(s) used " +
          "by previous replications, please delete them first", ResultCodes.SOURCE_BUCKET_EXCEPTION);
    }

    if (!bucketReplicationInfo.getBucketReplicationStage().equals(BucketReplicationStage.BATCH_REPLICATION)) {
      throw new OMException("Cannot start bucket replication since the current replication stage " +
          bucketReplicationInfo.getBucketReplicationStage() + " is not the same " +
          "as the expected stage " + BucketReplicationStage.BATCH_REPLICATION,
          ResultCodes.BUCKET_REPLICATION_STAGE_MISMATCH);
    }

    if (bucketReplicationInfo.getInitialBatchReplicationInstance() != null) {
      throw new OMException("Cannot start bucket replication since there is a non-empty " +
          "initial batch replication instance", ResultCodes.BUCKET_REPLICATION_STATE_MISMATCH);
    }

    if (bucketReplicationInfo.getIncrementalReplicationInstance() != null) {
      throw new OMException("Cannot start bucket replication since there is a non-empty " +
          "incremental replication state", ResultCodes.BUCKET_REPLICATION_STATE_MISMATCH);
    }

    if (bucketReplicationInfo.getLiveReplicationInstance() != null) {
      throw new OMException("Cannot start bucket replication since there is a non-empty " +
          "live replication state", ResultCodes.BUCKET_REPLICATION_STATE_MISMATCH);
    }
  }
}
