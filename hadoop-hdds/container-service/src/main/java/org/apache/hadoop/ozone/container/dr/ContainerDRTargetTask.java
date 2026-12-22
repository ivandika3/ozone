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

package org.apache.hadoop.ozone.container.dr;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRBlockDeltaRecord;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.io.retry.RetryPolicies;
import org.apache.hadoop.io.retry.RetryPolicy;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Target-side DR pull task for one container assignment.
 */
public class ContainerDRTargetTask implements ContainerDRTask {
  private static final Logger LOG =
      LoggerFactory.getLogger(ContainerDRTargetTask.class);
  static final long DEFAULT_EMPTY_PULL_RETRY_SLEEP_MILLIS = 1000L;

  /**
   * State of a DR target task.
   */
  public enum State {
    IDLE,
    STREAMING,
    NO_NEW_DELTAS,
    FALLBACK_REQUIRED,
    REASSIGNMENT_REQUIRED,
    CAUGHT_UP_CLOSED,
    FAILED,
    CANCELLED
  }

  private final DRStartTargetContainerReplicationCommand command;
  private final ContainerDRApplyManager applyManager;
  private final ContainerDRDeltaPuller deltaPuller;
  private final ContainerDRProgressReporter progressReporter;
  private final ContainerDRMetrics metrics;
  private final RetryPolicy emptyPullRetryPolicy;
  private final AtomicBoolean cancelled = new AtomicBoolean();
  private final Object lifecycleLock = new Object();
  private int emptyPullRetries;
  private volatile State state = State.IDLE;
  private volatile String lastError = "";

  public ContainerDRTargetTask(DRStartTargetContainerReplicationCommand command,
      ContainerDRApplyManager applyManager, ContainerDRDeltaPuller deltaPuller,
      ContainerDRProgressReporter progressReporter) {
    this(command, applyManager, deltaPuller, progressReporter, null);
  }

  public ContainerDRTargetTask(DRStartTargetContainerReplicationCommand command,
      ContainerDRApplyManager applyManager, ContainerDRDeltaPuller deltaPuller,
      ContainerDRProgressReporter progressReporter, ContainerDRMetrics metrics) {
    this(command, applyManager, deltaPuller, progressReporter, metrics,
        RetryPolicies.retryForeverWithFixedSleep(
            DEFAULT_EMPTY_PULL_RETRY_SLEEP_MILLIS, TimeUnit.MILLISECONDS));
  }

  ContainerDRTargetTask(DRStartTargetContainerReplicationCommand command,
      ContainerDRApplyManager applyManager, ContainerDRDeltaPuller deltaPuller,
      ContainerDRProgressReporter progressReporter, ContainerDRMetrics metrics,
      RetryPolicy emptyPullRetryPolicy) {
    this.command = command;
    this.applyManager = applyManager;
    this.deltaPuller = deltaPuller;
    this.progressReporter = progressReporter;
    this.metrics = metrics;
    this.emptyPullRetryPolicy = emptyPullRetryPolicy;
  }

  @Override
  public long getContainerID() {
    return command.getContainerID();
  }

  @Override
  public long getAssignmentEpoch() {
    return command.getAssignmentEpoch();
  }

  @Override
  public void cancel() {
    boolean cancel;
    synchronized (lifecycleLock) {
      cancel = cancelled.compareAndSet(false, true);
      if (cancel) {
        state = State.CANCELLED;
      }
    }
    if (cancel) {
      applyManager.cancel(command);
      deltaPuller.release(command);
    }
  }

  @Override
  public void run() {
    long watermark = applyManager.getDurableBlockCommitSequenceId();
    long reportedSourceBCSID = watermark;
    long reportedLatestPutBlockTime = 0L;
    long reportedOldestUnrecoveredPutBlockTime = 0L;
    try {
      if (!setStateIfActive(State.STREAMING)) {
        return;
      }
      while (!cancelled.get()) {
        long previousWatermark = watermark;
        // Step 1: We get the outstanding deltas from the source replica
        // This is the metadata / control phase, no data is going to be
        // transmitted. The deltas can contain deltas from multiple containers.
        DRContainerDeltaResponseProto response;
        try {
          response = deltaPuller.pull(command, watermark);
        } catch (IOException ex) {
          if (stopIfCancelled()) {
            return;
          }
          lastError = ex.getMessage() == null ? ex.toString() : ex.getMessage();
          reportedSourceBCSID = Math.max(reportedSourceBCSID, watermark);
          if (!reportProgress(watermark, reportedSourceBCSID,
              reportedLatestPutBlockTime,
              reportedOldestUnrecoveredPutBlockTime(watermark,
                  reportedSourceBCSID, reportedOldestUnrecoveredPutBlockTime),
              State.STREAMING, lastError, false)) {
            return;
          }
          if (metrics != null) {
            metrics.incrFailures();
          }
          backoffAfterEmptyPull();
          continue;
        }
        if (stopIfCancelled()) {
          return;
        }
        DatanodeDetails activeSource = deltaPuller.getLastSuccessfulSource(command);
        // Step 2: Fetch and apply the full blocks in the delta response.
        if (requiresFullCopyFallback(response)) {
          reportedSourceBCSID = Math.max(reportedSourceBCSID, sourceBcsId(response, watermark));
          reportedLatestPutBlockTime = Math.max(reportedLatestPutBlockTime, latestPutBlockTime(response));
          reportFullCopyFallback(watermark, Math.max(reportedSourceBCSID, finalBcsId(response)),
              reportedLatestPutBlockTime, reportedOldestUnrecoveredPutBlockTime, "DELTA_GAP", "DELTA_GAP");
          return;
        }
        if (isRetryableControlResponse(response)) {
          State reportState = responseStatus(response) ==
              DRContainerDeltaResponseProto.Status.DR_DELTA_NO_NEW_DELTAS ?
              State.NO_NEW_DELTAS : State.STREAMING;
          reportedSourceBCSID = Math.max(reportedSourceBCSID, sourceBcsId(response, watermark));
          reportedLatestPutBlockTime = Math.max(reportedLatestPutBlockTime, latestPutBlockTime(response));
          if (!reportProgress(watermark, reportedSourceBCSID,
              reportedLatestPutBlockTime,
              reportedOldestUnrecoveredPutBlockTime(watermark,
                  reportedSourceBCSID,
                  reportedOldestUnrecoveredPutBlockTime),
              reportState, response.getStatusReason(), false)) {
            return;
          }
          advanceFinalBlockCommitSequenceIdIfCaughtUp(response, watermark);
          if (isClosedCaughtUp(response, watermark)) {
            watermark = finalBcsId(response);
            reportedSourceBCSID = Math.max(reportedSourceBCSID,
                finalBcsId(response));
            reportProgress(watermark, reportedSourceBCSID,
                reportedLatestPutBlockTime,
                reportedOldestUnrecoveredPutBlockTime(watermark,
                    reportedSourceBCSID,
                    reportedOldestUnrecoveredPutBlockTime),
                State.CAUGHT_UP_CLOSED, "", true);
            return;
          }
          backoffAfterEmptyPull();
          continue;
        }
        ContainerDRApplyResult applyResult =
            applyManager.apply(response, activeSource, command.getSources(), command.getAssignmentEpoch());
        if (stopIfCancelled()) {
          return;
        }
        long appliedWatermark = applyResult.getDurableBlockCommitSequenceId();
        if (metrics != null && applyResult.getBlocksApplied() > 0) {
          metrics.incrBatches(1);
          metrics.incrBytes(applyResult.getBytesApplied());
        }
        if (appliedWatermark > watermark) {
          emptyPullRetries = 0;
        }
        watermark = Math.max(watermark, appliedWatermark);
        reportedSourceBCSID = Math.max(reportedSourceBCSID,
            applyResult.getSourceBlockCommitSequenceId());
        reportedLatestPutBlockTime = Math.max(reportedLatestPutBlockTime,
            applyResult.getLatestSourcePutBlockTime());
        reportedOldestUnrecoveredPutBlockTime = updateOldestUnrecoveredPutBlockTime(watermark,
            reportedSourceBCSID,
            reportedOldestUnrecoveredPutBlockTime,
            applyResult.getOldestUnrecoveredPutBlockTime());
        if (applyResult.isFallbackRequired()) {
          reportFullCopyFallback(watermark, Math.max(reportedSourceBCSID, finalBcsId(response)),
              reportedLatestPutBlockTime, reportedOldestUnrecoveredPutBlockTime,
              applyResult.getFallbackReason(), applyResult.getMessage());
          return;
        }
        if (!reportProgress(watermark, reportedSourceBCSID, reportedLatestPutBlockTime,
            reportedOldestUnrecoveredPutBlockTime, State.STREAMING,
            applyResult.getMessage(), false)) {
          return;
        }
        advanceFinalBlockCommitSequenceIdIfCaughtUp(response, watermark);
        if (isClosedCaughtUp(response, watermark)) {
          watermark = finalBcsId(response);
          reportedSourceBCSID = Math.max(reportedSourceBCSID, finalBcsId(response));
          reportedLatestPutBlockTime = Math.max(reportedLatestPutBlockTime, latestPutBlockTime(response));
          reportProgress(watermark, reportedSourceBCSID,
              reportedLatestPutBlockTime,
              reportedOldestUnrecoveredPutBlockTime(watermark,
                  reportedSourceBCSID,
                  reportedOldestUnrecoveredPutBlockTime),
              State.CAUGHT_UP_CLOSED, "", true);
          return;
        }
        if (watermark <= previousWatermark) {
          backoffAfterEmptyPull();
        }
      }
      stopIfCancelled();
    } catch (IOException | RuntimeException ex) {
      if (stopIfCancelled()) {
        return;
      }
      lastError = ex.getMessage() == null ? ex.toString() : ex.getMessage();
      reportedSourceBCSID = Math.max(reportedSourceBCSID, watermark);
      if (!reportProgress(watermark, reportedSourceBCSID, reportedLatestPutBlockTime,
          reportedOldestUnrecoveredPutBlockTime(watermark,
              reportedSourceBCSID, reportedOldestUnrecoveredPutBlockTime), State.FAILED, lastError, true)) {
        return;
      }
      if (metrics != null) {
        metrics.incrFailures();
      }
      LOG.warn("DR target pull failed for container {} assignment epoch {}",
          command.getContainerID(), command.getAssignmentEpoch(), ex);
    } finally {
      applyManager.release(command);
      deltaPuller.release(command);
    }
  }

  private void reportFullCopyFallback(long durable, long sourceBCSID, long latestPutBlockTime,
      long oldestUnrecoveredPutBlockTime, String reason, String message) {
    if (stopIfCancelled()) {
      return;
    }
    LOG.warn("DR target replication requires full-copy fallback for container {} epoch {} at BCSID {}: {}",
        command.getContainerID(), command.getAssignmentEpoch(), sourceBCSID, message);
    reportProgress(durable, sourceBCSID, latestPutBlockTime,
        reportedOldestUnrecoveredPutBlockTime(durable, sourceBCSID, oldestUnrecoveredPutBlockTime),
        State.FALLBACK_REQUIRED, reason, true);
  }

  public State getState() {
    return state;
  }

  public String getLastError() {
    return lastError;
  }

  private boolean stopIfCancelled() {
    synchronized (lifecycleLock) {
      if (cancelled.get()) {
        state = State.CANCELLED;
        return true;
      }
      return false;
    }
  }

  private boolean setStateIfActive(State nextState) {
    synchronized (lifecycleLock) {
      if (cancelled.get()) {
        state = State.CANCELLED;
        return false;
      }
      state = nextState;
      return true;
    }
  }

  private boolean reportProgress(long durable, long source,
      long latestPutBlockTime, long oldestUnrecoveredPutBlockTime,
      State reportState, String message, boolean updateState) {
    synchronized (lifecycleLock) {
      if (cancelled.get()) {
        state = State.CANCELLED;
        return false;
      }
      if (updateState) {
        state = reportState;
      }
      progressReporter.report(command, durable, source, latestPutBlockTime,
          oldestUnrecoveredPutBlockTime, reportState, message);
      return true;
    }
  }

  private static long updateOldestUnrecoveredPutBlockTime(long durable,
      long source, long previous, long candidate) {
    if (durable >= source) {
      return 0L;
    }
    return candidate > 0 ? candidate : previous;
  }

  private static long reportedOldestUnrecoveredPutBlockTime(long durable,
      long source, long oldestUnrecoveredPutBlockTime) {
    return durable >= source ? 0L : oldestUnrecoveredPutBlockTime;
  }

  private void backoffAfterEmptyPull() throws IOException {
    if (cancelled.get()) {
      return;
    }
    RetryPolicy.RetryAction action;
    try {
      action = emptyPullRetryPolicy.shouldRetry(
          new IOException("DR delta pull did not advance"),
          ++emptyPullRetries, 0, true);
    } catch (Exception e) {
      throw new IOException("DR delta pull retry policy failed for " +
          "container " + command.getContainerID(), e);
    }
    if (action.action == RetryPolicy.RetryAction.RetryDecision.FAIL) {
      throw new IOException("DR delta pull retry policy rejected retry for " +
          "container " + command.getContainerID() + ": " + action.reason);
    }
    try {
      if (action.delayMillis > 0) {
        Thread.sleep(action.delayMillis);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while waiting to retry empty DR " +
          "delta pull for container " + command.getContainerID(), e);
    }
  }

  /**
   * Advances the target's physical BCSID after explicit delta exhaustion.
   *
   * <p>Non-EOF PutBlocks advance the closed source's physical BCSID but do not
   * produce user-visible EOF deltas. Once the source explicitly reports no
   * newer deltas, the target can adopt that final BCSID for promotion without
   * adding a block that was never finalized by an EOF PutBlock. Validation
   * derives its BCSID separately from the target's live blocks.
   */
  private void advanceFinalBlockCommitSequenceIdIfCaughtUp(
      DRContainerDeltaResponseProto response, long watermark)
      throws IOException {
    long finalBcsId = finalBcsId(response);
    if (sourceConfirmsNoMoreDeltas(response) &&
        isClosed(response) && watermark >= sourceBcsId(response, watermark) &&
        finalBcsId > watermark) {
      applyManager.advanceFinalBlockCommitSequenceId(
          command.getContainerID(), finalBcsId, command.getAssignmentEpoch());
    }
  }

  private static long latestPutBlockTime(DRContainerDeltaResponseProto response) {
    long latest = 0;
    for (DRBlockDeltaRecord delta : response.getDeltaList()) {
      latest = Math.max(latest, delta.getPutBlockTime());
    }
    return latest;
  }

  private static DRContainerDeltaResponseProto.Status responseStatus(
      DRContainerDeltaResponseProto response) {
    if (response.hasStatus() && response.getStatus() !=
        DRContainerDeltaResponseProto.Status.DR_DELTA_UNKNOWN) {
      return response.getStatus();
    }
    return response.getDeltaCount() > 0 ?
        DRContainerDeltaResponseProto.Status.DR_DELTA_OK :
        DRContainerDeltaResponseProto.Status.DR_DELTA_NO_NEW_DELTAS;
  }

  private static boolean isRetryableControlResponse(
      DRContainerDeltaResponseProto response) {
    switch (responseStatus(response)) {
    case DR_DELTA_NO_NEW_DELTAS:
    case DR_DELTA_CONTAINER_NOT_FOUND:
    case DR_DELTA_TABLE_UNAVAILABLE:
    case DR_DELTA_GAP:
      return response.getDeltaCount() == 0;
    case DR_DELTA_OK:
    case DR_DELTA_CLEANED_UP:
    case DR_DELTA_UNKNOWN:
    default:
      return false;
    }
  }

  private static boolean requiresFullCopyFallback(
      DRContainerDeltaResponseProto response) {
    return isClosed(response) && responseStatus(response) ==
        DRContainerDeltaResponseProto.Status.DR_DELTA_GAP;
  }

  private static boolean isClosedCaughtUp(
      DRContainerDeltaResponseProto response, long watermark) {
    return isClosed(response) && sourceConfirmsNoMoreDeltas(response) &&
        watermark >= sourceBcsId(response, watermark) &&
        watermark <= finalBcsId(response);
  }

  /**
   * Returns whether the source confirms that there are no more deltas.
   *
   * <p>For example, the source may have deltas at BCSID 20 and 45 while the
   * current page contains only delta 20. If the target treats that page as the
   * end and advances to BCSID 45, the next request starts from 45 and skips the
   * delta at 45. The target must instead request again from BCSID 20 and receive
   * {@code DR_DELTA_NO_NEW_DELTAS} with zero deltas before advancing.
   */
  private static boolean sourceConfirmsNoMoreDeltas(
      DRContainerDeltaResponseProto response) {
    return response.hasStatus() && response.getStatus() ==
        DRContainerDeltaResponseProto.Status.DR_DELTA_NO_NEW_DELTAS &&
        response.getDeltaCount() == 0;
  }

  private static boolean isClosed(DRContainerDeltaResponseProto response) {
    return response.hasSourceContainerState() &&
        response.getSourceContainerState() ==
            org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos
                .ContainerDataProto.State.CLOSED;
  }

  private static long finalBcsId(DRContainerDeltaResponseProto response) {
    if (response.hasSourceFinalBlockCommitSequenceId()) {
      return response.getSourceFinalBlockCommitSequenceId();
    }
    return sourceBcsId(response, 0L);
  }

  private static long sourceBcsId(DRContainerDeltaResponseProto response,
      long defaultValue) {
    return response.hasSourceBlockCommitSequenceId() ?
        response.getSourceBlockCommitSequenceId() : defaultValue;
  }

}
