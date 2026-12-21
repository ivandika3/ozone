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

import com.google.common.annotations.VisibleForTesting;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.sync.BucketReplicationCoordinator.BucketReplicationRunner.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class is in charge of handling the lifecycle of a single bucket replication pair.
 */
public class BucketReplicationCoordinator {

  private static final Logger LOG = LoggerFactory.getLogger(BucketReplicationCoordinator.class);

  private volatile Thread currentReplicationThread;
  private volatile BucketReplicationRunner task = null;
  private final ReentrantLock lock;
  private final OzoneManager ozoneManager;
  private final OmBucketReplicationArgs bucketReplicationArgs;
  private final BucketReplicationManager bucketReplicationManager;

  private BucketReplicationCoordinator(OzoneManager ozoneManager, OmBucketReplicationArgs bucketReplicationArgs) {
    this.ozoneManager = ozoneManager;
    this.bucketReplicationArgs = bucketReplicationArgs;
    this.bucketReplicationManager = ozoneManager.getBucketReplicationManager();
    this.lock = new ReentrantLock();
  }

  @VisibleForTesting
  protected BucketReplicationCoordinator() {
    lock = null;
    ozoneManager = null;
    bucketReplicationArgs = null;
    bucketReplicationManager = null;
  }

  public static BucketReplicationCoordinator create(OzoneManager ozoneManager,
      OmBucketReplicationInfo bucketReplicationInfo) {
    BucketReplicationCoordinator bucketReplicationCoordinator =
        new BucketReplicationCoordinator(ozoneManager, bucketReplicationInfo.toBucketReplicationArgs());
    bucketReplicationCoordinator.start(bucketReplicationInfo);
    return bucketReplicationCoordinator;
  }

  public boolean isReplicationTaskRunning() {
    return (null != task && task.getTaskStatus() == Status.RUNNING);
  }

  private boolean canReplicationTaskStart() {
    return (null == task || task.getTaskStatus() == Status.STOPPED);
  }

  public Status getReplicationTaskStatus() {
    return null != task ? task.getTaskStatus() : Status.STOPPED;
  }

  private boolean canReplicationTaskStop() {
    return isReplicationTaskRunning();
  }

  public void start(OmBucketReplicationInfo bucketReplicationInfo) {
    lock.lock();
    try {
      boolean shouldRun = validateState(false);
      if (!shouldRun) {
        return;
      }
      startReplicationTaskThread(bucketReplicationInfo);
    } finally {
      lock.unlock();
    }
  }

  private void startReplicationTaskThread(OmBucketReplicationInfo bucketReplicationInfo) {
    task = new BucketReplicationRunner(bucketReplicationInfo.getId(),
        bucketReplicationArgs, ozoneManager, bucketReplicationManager);
    Thread thread = new Thread(task);
    thread.setName("BucketReplicationRunner-" + bucketReplicationInfo.getId());
    thread.setDaemon(true);
    thread.start();
    currentReplicationThread = thread;
    LOG.info("Starting bucket replication task for bucket replication {}", bucketReplicationInfo.getId());
  }

  public void stop() {
    lock.lock();
    Thread replicationTaskThread;
    try {
      if (!validateState(true)) {
        LOG.warn("Cannot stop Replication task because it's not running or stopping");
        return;
      }
      LOG.info("Trying to stop bucket replication task {}", this);
      task.stop();
      replicationTaskThread = currentReplicationThread;
    } finally {
      lock.unlock();
    }

    blockTillTaskStop(replicationTaskThread);
  }

  private static void blockTillTaskStop(Thread replicationThread) {
    // NOTE: join should be called outside the lock in hierarchy
    // to avoid locking others waiting
    // wait for replication thread to die with interrupt
    replicationThread.interrupt();
    LOG.info("Bucket Replication coordinator waiting for {} to stop", replicationThread);
    try {
      replicationThread.join();
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
    }
    LOG.info("Bucket replication task thread {} stopped successfully.", replicationThread);
  }

  /**
   * Runs the replication tasks of a single bucket replication until it is stopped.
   */
  public static class BucketReplicationRunner implements Runnable {

    private volatile Status taskStatus = Status.RUNNING;

    private final String bucketReplicationId;
    private final BucketReplicationManager bucketReplicationManager;
    private final OmBucketReplicationArgs bucketReplicationArgs;
    private final OzoneManager ozoneManager;

    /**
     * Status of the bucket replication runner.
     */
    public enum Status {
      RUNNING,
      STOPPING,
      STOPPED,
    }

    public BucketReplicationRunner(String bucketReplicationId, OmBucketReplicationArgs bucketReplicationArgs,
        OzoneManager ozoneManager, BucketReplicationManager bucketReplicationManager) {
      this.bucketReplicationId = bucketReplicationId;
      this.bucketReplicationArgs = bucketReplicationArgs;
      this.bucketReplicationManager = bucketReplicationManager;
      this.ozoneManager = ozoneManager;
    }

    @Override
    public void run() {
      try {
        while (true) {
          if (shouldStop()) {
            LOG.info("Bucket replication {} runner has been interrupted or stopped", bucketReplicationId);
            return;
          }

          OmBucketReplicationInfo bucketReplicationInfo =
              bucketReplicationManager.getBucketReplication(bucketReplicationArgs);

          if (!bucketReplicationInfo.getBucketReplicationStatus().equals(BucketReplicationStatus.RUNNING)) {
            LOG.info("Expected the bucket replication status to be {}, but found {}, stopping the task",
                BucketReplicationStatus.RUNNING, bucketReplicationInfo.getBucketReplicationStatus());
            return;
          }

          BucketReplicationTask bucketReplicationTask = getCurrentReplicationTask(
              bucketReplicationInfo.getBucketReplicationStage());

          bucketReplicationTask.preExecute();

          if (shouldStop()) {
            LOG.info("Bucket replication {} runner has been interrupted or stopped", bucketReplicationId);
            return;
          }

          bucketReplicationTask.execute();

          if (shouldStop()) {
            LOG.info("Bucket replication {} runner has been interrupted or stopped", bucketReplicationId);
            return;
          }

          // Update the replication stage if needed
          bucketReplicationTask.postExecute();

          LOG.info("Bucket replication {} task for stage {} has been executed successfully, waiting for {}ms " +
              "before executing the next task", bucketReplicationId, bucketReplicationInfo.getBucketReplicationStage(),
              bucketReplicationTask.getNextExecuteDelayMs());

          // This can be interrupted in blockTillTaskStop
          Thread.sleep(bucketReplicationTask.getNextExecuteDelayMs());
        }
      } catch (InterruptedException e) {
        LOG.info("BucketReplicationRunner is interrupted", e);
      } catch (Exception e) {
        // TODO(BR): Transition to bucket replication to failed
        LOG.error("BucketReplicationCoordinator for bucket replication {} encountered and exception, " +
            "transition to FAILED", bucketReplicationArgs, e);
      } finally {
        synchronized (this) {
          taskStatus = Status.STOPPED;
        }
      }
    }

    private BucketReplicationTask getCurrentReplicationTask(BucketReplicationStage replicationStage) {
      switch (replicationStage) {
      case BATCH_REPLICATION:
        return new InitialBatchReplicationTaskImpl(bucketReplicationArgs, ozoneManager, bucketReplicationManager);
      case INCREMENTAL_REPLICATION:
        return new IncrementalReplicationTaskImpl(bucketReplicationArgs, ozoneManager, bucketReplicationManager);
      case LIVE_REPLICATION:
      default:
        throw new UnsupportedOperationException("The replication stage " + replicationStage
            + " is not supported yet");
      }
    }

    private boolean isReplicationTaskRunning() {
      return taskStatus == Status.RUNNING;
    }

    private boolean shouldStop() {
      return Thread.currentThread().isInterrupted() || (!ozoneManager.isLeaderReady() && isReplicationTaskRunning());
    }

    public Status getTaskStatus() {
      return taskStatus;
    }

    public void stop() {
      synchronized (this) {
        if (taskStatus == Status.RUNNING) {
          taskStatus = Status.STOPPING;
        }
      }
    }
  }

  private boolean validateState(boolean expectedRunning) {
    if (!ozoneManager.isLeaderReady()) {
      LOG.warn("OM is not leader ready");
      return false;
    }

    if (!expectedRunning && !canReplicationTaskStart()) {
      LOG.warn("Expect BucketReplicationRunner to not be in running state, but state is actually {}",
          getReplicationTaskStatus());
      return false;
    }
    if (expectedRunning && !canReplicationTaskStop()) {
      LOG.warn("Expect BucketReplicationRunner state to be in running state, but state is actually {}",
          getReplicationTaskStatus());
      return false;
    }
    return true;
  }
}
