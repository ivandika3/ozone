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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRBlockDeltaRecord;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRChunkPayloadProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.common.Checksum;
import org.apache.hadoop.ozone.common.ChecksumData;
import org.apache.hadoop.ozone.common.ChunkBuffer;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.helpers.ChunkInfo;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.DispatcherContext;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager;
import org.apache.hadoop.ozone.container.replication.DRBlockUnavailableException;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies target-pulled DR deltas and tracks the target durable watermark.
 *
 * <p>The normal Ratis write path accepts {@code applyTransaction} calls in log
 * order, but dispatches the actual container operation to per-container task
 * queues backed by an executor. That allows the state machine to have multiple
 * writes in progress while preserving the ordered commit point through the
 * Ratis log index. DR target apply follows the same separation of work and
 * progress: a target task pulls one delta batch at a time, while this manager
 * may fetch blocks and commit several full block deltas from that batch in
 * parallel.</p>
 *
 * <p>The consistency guarantee is that the data-bearing durable DR watermark is
 * always an ordered prefix of full block deltas returned by the source. Source
 * BCSIDs can be sparse because intermediate incremental chunk PutBlocks are not
 * recorded as DR deltas. Higher full block deltas may finish first and may be
 * present in the local block table as sparse completions, but they are not
 * reported to SCM, written to the target container metadata BCSID, or used for
 * source cleanup until every lower returned full block delta has also
 * completed. Once the source container is closed and the target has applied the
 * latest source full block delta, the target may fast-forward the container
 * metadata BCSID to the source's final close BCSID. That final advance contains
 * no additional block data, but it lets promotion compare the DR replica
 * against the closed source replica's container-level BCSID.</p>
 *
 * <p>After a restart, sparse completed state in memory is gone. If the source
 * sends the same higher BCSID again during retry or replay, it can still be
 * reused if the local block table already has a committed block whose metadata
 * exactly matches the source delta. Chunk-only partial data is not considered a
 * committed completion and can be overwritten by a retry.</p>
 */
public class ContainerDRApplyManager {
  private static final Logger LOG =
      LoggerFactory.getLogger(ContainerDRApplyManager.class);

  private static final long NO_ACTIVE_LEASE = -1L;
  private static final Executor DIRECT_EXECUTOR = Runnable::run;
  private final KeyValueContainer targetContainer;
  private final long activeAssignmentEpoch;
  private final ContainerDRBlockFetchScheduler blockFetchScheduler;
  private final ChunkManager chunkManager;
  private final Executor applyExecutor;
  private final int applyParallelism;
  private final AtomicBoolean cancelled = new AtomicBoolean();

  /*
   * Successful deltas that may be above the current durable watermark. The map
   * is intentionally only an in-memory accelerator; restart recovery relies on
   * exact block-table metadata reuse instead of trusting sparse in-memory state.
   */
  private final NavigableMap<Long, Long> completedPutBlockTimes =
      new TreeMap<>();

  /*
   * PutBlock times observed for non-durable deltas. This lets progress reports
   * expose the oldest missing BCSID's PutBlock time when parallel apply creates
   * a gap.
   */
  private final NavigableMap<Long, Long> knownPutBlockTimes =
      new TreeMap<>();

  ContainerDRApplyManager(KeyValueContainer targetContainer,
      long activeAssignmentEpoch,
      ContainerDRBlockFetchScheduler blockFetchScheduler,
      ChunkManager chunkManager, ApplyOptions applyOptions) {
    this.targetContainer = Objects.requireNonNull(targetContainer,
        "targetContainer");
    this.activeAssignmentEpoch = activeAssignmentEpoch;
    this.blockFetchScheduler = blockFetchScheduler;
    this.chunkManager = chunkManager;
    this.applyExecutor = applyOptions.getApplyExecutor() == null ?
        DIRECT_EXECUTOR : applyOptions.getApplyExecutor();
    this.applyParallelism = Math.max(1, applyOptions.getApplyParallelism());
  }

  public synchronized long getDurableBlockCommitSequenceId() {
    return targetContainer.getContainerData().getBlockCommitSequenceId();
  }

  public void release(DRStartTargetContainerReplicationCommand command) {
    if (blockFetchScheduler != null) {
      blockFetchScheduler.release(command);
    }
    clearTransientPutBlockProgress();
  }

  public void cancel(DRStartTargetContainerReplicationCommand command) {
    cancelled.set(true);
    if (blockFetchScheduler != null) {
      blockFetchScheduler.release(command);
    }
  }

  /**
   * Applies one pulled DR delta batch.
   *
   * <p>Each eligible delta above the current durable watermark is submitted as
   * an independent block apply task. Block fetch and write can therefore overlap
   * across blocks, bounded by the per-container apply parallelism. The final
   * block metadata commit and durable watermark advancement are serialized by
   * this manager.</p>
   *
   * <p>For example, if the durable watermark is 10 and the pulled batch contains
   * full block delta BCSIDs 13, 21, and 34, all three may apply in parallel. If
   * 21 and 34 finish before 13, this method records those higher completions
   * but still returns 10 as the durable watermark. Once 13 later succeeds, the
   * completed returned-delta prefix becomes 13 through 34, so the durable
   * watermark advances to 34 in one step. Deltas for the same block local ID are
   * serialized even when apply parallelism is greater than one, so parallel
   * apply never writes the same block concurrently.</p>
   *
   * <p>Failures are isolated to the failing BCSID. Successful higher BCSIDs are
   * retained as sparse completions, and the returned durable watermark advances
   * only through the ordered completed prefix of returned full block deltas. If
   * a lower returned full block delta is still missing,
   * {@link ContainerDRApplyResult#getOldestUnrecoveredPutBlockTime()}
   * identifies the PutBlock time for that gap so SCM reports RPO lag from the
   * earliest unrecovered full block write, not from the newest source write.</p>
   *
   * @param response pulled source delta batch for one container
   * @param source source datanode that supplied the delta batch
   * @param sources assignment source replicas available for chunk reads
   * @param assignmentEpoch active DR assignment epoch
   * @return batch apply result with source progress and ordered durable
   *     target progress
   * @throws IOException if the batch cannot be processed at the assignment or
   *     infrastructure level
   */
  public ContainerDRApplyResult apply(DRContainerDeltaResponseProto response,
      DatanodeDetails source, List<DatanodeDetails> sources,
      long assignmentEpoch) throws IOException {
    long containerID = response.getContainerID();
    checkActiveTarget(containerID, assignmentEpoch);
    long durable = getDurableBlockCommitSequenceId();
    long sourceBCSID = sourceBlockCommitSequenceId(response, durable);
    long latestPutBlockTime = latestPutBlockTime(response);
    List<CompletableFuture<DeltaApplyOutcome>> futures = new ArrayList<>();
    Map<Long, CompletableFuture<DeltaApplyOutcome>> existingDeltaApplies = new HashMap<>();
    Semaphore permits = new Semaphore(applyParallelism);
    try {
      for (DRBlockDeltaRecord delta : response.getDeltaList()) {
        long bcsId = delta.getBlockCommitSequenceId();
        if (bcsId > durable) {
          synchronized (this) {
            knownPutBlockTimes.put(bcsId, delta.getPutBlockTime());
          }
          // Serialize apply with a per-localID future chain, so deltas for the
          // same block still run sequentially without tying up apply permits
          // or executor tasks while waiting.
          long localID = delta.getLocalID();
          CompletableFuture<DeltaApplyOutcome> previous = existingDeltaApplies.get(localID);
          CompletableFuture<DeltaApplyOutcome> future = previous == null ?
              scheduleDeltaApply(response, delta, source, sources, assignmentEpoch, permits) :
              previous.thenCompose(outcome -> outcome.isSuccessful() ?
                  scheduleDeltaApplyUnchecked(response, delta, source, sources,
                      assignmentEpoch, permits) :
                  CompletableFuture.completedFuture(DeltaApplyOutcome.failed(
                      delta.getBlockCommitSequenceId(), delta.getPutBlockTime(),
                      "Earlier DR delta for block " + localID + " failed")));
          existingDeltaApplies.put(localID, future);
          futures.add(future);
        }
      }
    } catch (IOException | RuntimeException ex) {
      cancelFutures(futures);
      throw ex;
    }
    long bytesApplied = 0L;
    long blocksApplied = 0L;
    String message = "";
    String blockUnavailableMessage = null;
    for (CompletableFuture<DeltaApplyOutcome> future : futures) {
      DeltaApplyOutcome outcome;
      try {
        outcome = future.join();
      } catch (CompletionException ex) {
        Throwable cause = ex.getCause() == null ? ex : ex.getCause();
        throw new IOException("Failed to apply DR delta for container " +
            containerID, cause);
      }
      if (outcome.isSuccessful()) {
        recordCompletedOutcome(containerID, assignmentEpoch, outcome);
        bytesApplied += outcome.getBytesApplied();
        blocksApplied += outcome.getBlocksApplied();
      } else if (message.isEmpty()) {
        message = outcome.getMessage();
      }
      if (outcome.blockUnavailable) {
        blockUnavailableMessage = outcome.getMessage();
      }
    }
    long applied = advanceDurableWatermark(containerID, durable,
        assignmentEpoch);
    if (applied > durable) {
      LOG.debug("Applied DR deltas for container {} from BCSID {} to {}",
          containerID, durable, applied);
    }
    // Finish the batch before requesting fallback so parallel applies cannot
    // race with cleanup of the partial target. Open sources remain retryable.
    boolean isBlockUnavailable = blockUnavailableMessage != null && response.getSourceContainerState() ==
        ContainerProtos.ContainerDataProto.State.CLOSED;
    ContainerDRApplyResult result = new ContainerDRApplyResult(applied, sourceBCSID,
        latestPutBlockTime,
        oldestUnrecoveredPutBlockTime(applied, sourceBCSID), bytesApplied,
        blocksApplied, isBlockUnavailable ? blockUnavailableMessage : message);
    return isBlockUnavailable ? result.withFallbackRequired("BLOCK_UNAVAILABLE") : result;
  }

  private static void acquireApplyPermit(long containerID, Semaphore permits)
      throws IOException {
    try {
      permits.acquire();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while waiting to apply DR delta for " +
          "container " + containerID, ex);
    }
  }

  private CompletableFuture<DeltaApplyOutcome> scheduleDeltaApplyUnchecked(
      DRContainerDeltaResponseProto response, DRBlockDeltaRecord delta,
      DatanodeDetails source, List<DatanodeDetails> sources,
      long assignmentEpoch, Semaphore permits) {
    try {
      return scheduleDeltaApply(response, delta, source, sources,
          assignmentEpoch, permits);
    } catch (IOException ex) {
      CompletableFuture<DeltaApplyOutcome> failed = new CompletableFuture<>();
      failed.completeExceptionally(ex);
      return failed;
    }
  }

  private CompletableFuture<DeltaApplyOutcome> scheduleDeltaApply(
      DRContainerDeltaResponseProto response, DRBlockDeltaRecord delta,
      DatanodeDetails source, List<DatanodeDetails> sources,
      long assignmentEpoch, Semaphore permits) throws IOException {
    long containerID = response.getContainerID();
    long bcsId = delta.getBlockCommitSequenceId();
    acquireApplyPermit(containerID, permits);
    try {
      return CompletableFuture.supplyAsync(() -> {
        try {
          return applyDelta(containerID, delta, source, sources, assignmentEpoch);
        } catch (DRBlockUnavailableException ex) {
          return DeltaApplyOutcome.blockUnavailable(bcsId, delta.getPutBlockTime(), ex.getMessage());
        } catch (IOException ex) {
          return DeltaApplyOutcome.failed(bcsId, delta.getPutBlockTime(),
              ex.getMessage());
        } finally {
          permits.release();
        }
      }, applyExecutor);
    } catch (RuntimeException ex) {
      permits.release();
      throw ex;
    }
  }

  private static void cancelFutures(
      List<CompletableFuture<DeltaApplyOutcome>> futures) {
    for (CompletableFuture<DeltaApplyOutcome> future : futures) {
      future.cancel(true);
    }
  }

  private synchronized void recordCompletedOutcome(long containerID,
      long assignmentEpoch, DeltaApplyOutcome outcome) throws IOException {
    checkActiveTarget(containerID, assignmentEpoch);
    completedPutBlockTimes.put(outcome.getBlockCommitSequenceId(),
        outcome.getPutBlockTime());
  }

  private DeltaApplyOutcome applyDelta(long containerID, DRBlockDeltaRecord delta,
      DatanodeDetails source, List<DatanodeDetails> sources,
      long assignmentEpoch) throws IOException {
    checkActiveTarget(containerID, assignmentEpoch);
    List<DatanodeDetails> candidateSources = candidateSources(source, sources,
        containerID);
    if (candidateSources.isEmpty()) {
      throw new IOException("DR source datanode is required to fetch block " +
          "for container " + containerID);
    }
    validateFullBlockDelta(delta);
    if (reusableCommittedBlock(delta)) {
      return DeltaApplyOutcome.applied(delta, 0L, 0L);
    }
    BlockData deltaBlockData = BlockData.getFromProtoBuf(delta.getBlockData());
    deltaBlockData.setBlockCommitSequenceId(delta.getBlockCommitSequenceId());
    try {
      fetchAndWriteBlock(containerID, delta, candidateSources.get(0),
          candidateSources, assignmentEpoch, deltaBlockData, chunkManager);
      checkActiveTarget(containerID, assignmentEpoch);
      chunkManager.finishWriteChunks(targetContainer, deltaBlockData);
    } catch (IOException ex) {
      try {
        chunkManager.abortWriteChunks(targetContainer, deltaBlockData);
      } catch (IOException abortEx) {
        ex.addSuppressed(abortEx);
      }
      throw ex;
    }
    checkActiveTarget(containerID, assignmentEpoch);
    persistBlockData(deltaBlockData);
    return DeltaApplyOutcome.applied(delta, delta.getCommittedLength(), 1L);
  }

  private void fetchAndWriteBlock(long containerID, DRBlockDeltaRecord delta,
      DatanodeDetails source, List<DatanodeDetails> sources,
      long assignmentEpoch, BlockData blockData, ChunkManager targetChunkManager)
      throws IOException {
    // The delta source proves the committed block identity. Block payloads are
    // still fetched from any assignment source replica so a read-path failure
    // on that delta source does not block applying the committed BCSID.
    ApplyingBlockPayloadWriter writer = new ApplyingBlockPayloadWriter(
        containerID, delta, blockData, targetChunkManager);
    blockFetchScheduler.fetchBlock(sources, source, containerID,
        assignmentEpoch, delta.getBlockData(), writer);
  }

  private static List<DatanodeDetails> candidateSources(DatanodeDetails source,
      List<DatanodeDetails> sources, long containerID) {
    List<DatanodeDetails> candidates = new ArrayList<>();
    // Prefer the source that supplied the delta batch, then fall back to other
    // source replicas for block payloads. This keeps delta failover and block
    // fetch failover independent while preserving BCSID correctness.
    if (source != null) {
      candidates.add(source);
    }
    boolean sourceInList = source == null;
    if (sources != null) {
      for (DatanodeDetails candidate : sources) {
        if (candidate == null) {
          continue;
        }
        if (candidate.equals(source)) {
          sourceInList = true;
        }
        if (!candidates.contains(candidate)) {
          candidates.add(candidate);
        }
      }
    }
    if (!sourceInList) {
      LOG.warn("Active DR source {} is not in assignment source list for " +
          "container {}; continuing defensively", source.getUuidString(),
          containerID);
    }
    return candidates;
  }

  /**
   * Writes the validated payloads for one fetched DR full block into the target
   * container.
   *
   * <p>The writer keeps target-side chunk progress aligned with the block data
   * from the delta record before the block metadata is committed.</p>
   */
  private final class ApplyingBlockPayloadWriter implements ContainerDRBlockPayloadWriter {
    private final long containerID;
    private final DRBlockDeltaRecord delta;
    private final BlockData blockData;
    private final ChunkManager chunkManager;

    private ApplyingBlockPayloadWriter(long containerID,
        DRBlockDeltaRecord delta, BlockData blockData,
        ChunkManager chunkManager) {
      this.containerID = containerID;
      this.delta = delta;
      this.blockData = blockData;
      this.chunkManager = chunkManager;
    }

    @Override
    public void write(DRChunkPayloadProto payload) throws IOException {
      checkActiveTarget(containerID, activeAssignmentEpoch);
      ContainerProtos.ChunkInfo chunkProto = payload.getChunkData();
      if (!payload.getBlockID().equals(delta.getBlockData().getBlockID())) {
        throw new IOException("DR streamed chunk response does not match " +
                "request for container " + containerID);
      }
      long expectedLength = chunkProto.getLen();
      if (payload.getData().size() != expectedLength) {
        throw new IOException("DR streamed chunk response length " +
                payload.getData().size() + " does not match expected length " +
                expectedLength + " for container " + containerID);
      }
      ChunkInfo chunkInfo = ChunkInfo.getFromProtoBuf(chunkProto);
      ChecksumData checksumData = chunkInfo.getChecksumData();
      ByteString chunkBytes = payload.getData();
      if (checksumData != null) {
        Checksum.verifyChecksum(chunkBytes.asReadOnlyByteBuffer(), checksumData, 0);
      }
      DispatcherContext context = DispatcherContext
              .newBuilder(DispatcherContext.Op.HANDLE_WRITE_CHUNK)
              .setStage(DispatcherContext.WriteChunkStage.COMBINED)
              .build();
      chunkManager.writeChunk(targetContainer, blockData.getBlockID(), chunkInfo,
              ChunkBuffer.wrap(chunkBytes.asReadOnlyByteBuffer()), context);
      checkActiveTarget(containerID, activeAssignmentEpoch);
    }
  }

  private void checkActiveTarget(long containerID, long assignmentEpoch)
      throws IOException {
    if (cancelled.get()) {
      throw new IOException("Cancelled DR assignment epoch " +
          assignmentEpoch + " for container " + containerID);
    }
    if (activeAssignmentEpoch != NO_ACTIVE_LEASE &&
        activeAssignmentEpoch != assignmentEpoch) {
      throw new IOException("Stale DR assignment epoch " + assignmentEpoch +
          " for container " + containerID + ", active assignment epoch is " +
          activeAssignmentEpoch);
    }
    if (!targetContainer.getContainerData().isDrReplica() ||
        targetContainer.getContainerData().getDrAssignmentEpoch() !=
            assignmentEpoch ||
        targetContainer.getContainerData().getState() ==
            ContainerProtos.ContainerDataProto.State.DELETED) {
      throw new IOException("DR target container " + containerID +
          " is no longer owned by assignment epoch " + assignmentEpoch);
    }
  }

  /**
   * Checks whether the target already has the exact full block snapshot
   * described by this delta and can therefore advance DR apply progress without
   * fetching or writing the block's chunks again.
   */
  private boolean reusableCommittedBlock(DRBlockDeltaRecord delta)
      throws IOException {
    KeyValueContainerData containerData = targetContainer.getContainerData();
    long localID = delta.getBlockData().getBlockID().getLocalID();
    BlockData expected = BlockData.getFromProtoBuf(delta.getBlockData());
    expected.setBlockCommitSequenceId(delta.getBlockCommitSequenceId());
    try (DBHandle db = BlockUtils.getDB(containerData,
        containerData.getVolume().getConf())) {
      BlockData existing = db.getStore().getBlockDataTable()
          .get(containerData.getBlockKey(localID));
      if (existing == null) {
        return false;
      }
      if (existing.getBlockCommitSequenceId() ==
          delta.getBlockCommitSequenceId() &&
          existing.getSize() == delta.getCommittedLength() &&
          existing.getProtoBufMessage().equals(expected.getProtoBufMessage())) {
        return true;
      }
      if (existing.getBlockCommitSequenceId() <
          delta.getBlockCommitSequenceId()) {
        return false;
      }
      throw new IOException("Committed DR block " + localID +
          " in container " + containerData.getContainerID() +
          " does not match source BCSID " +
          delta.getBlockCommitSequenceId());
    }
  }

  private static void validateFullBlockDelta(DRBlockDeltaRecord delta)
      throws IOException {
    ContainerProtos.BlockData deltaBlockData = delta.getBlockData();
    long chunkLength = 0L;
    for (ContainerProtos.ChunkInfo chunk : deltaBlockData.getChunksList()) {
      chunkLength += chunk.getLen();
    }
    if (deltaBlockData.getSize() != delta.getCommittedLength() ||
        chunkLength != delta.getCommittedLength()) {
      throw new IOException("DR full block delta for block " +
          delta.getLocalID() + " in container " + delta.getContainerID() +
          " has " + chunkLength + " chunk bytes and block size " +
          deltaBlockData.getSize() + ", expected committed length " +
          delta.getCommittedLength());
    }
  }

  /**
   * Advances the durable DR watermark after one batch of deltas has finished
   * applying, preserving source BCSID order even when individual blocks were
   * applied in parallel.
   *
   * <p>{@code knownPutBlockTimes} records every BCSID observed above the
   * previous durable watermark, while {@code completedPutBlockTimes} records
   * only those whose apply work has completed successfully. The durable
   * watermark can move only through the ordered known full block delta range.
   * This means a later full block delta may finish first, but it is not
   * reported durable until the earliest missing known BCSID also completes.
   *
   * <p>Once the watermark is persisted, transient progress entries at or below
   * it are removed so retries and later batches keep only unresolved future
   * PutBlocks.
   */
  private synchronized long advanceDurableWatermark(long containerID,
      long durable, long assignmentEpoch) throws IOException {
    checkActiveTarget(containerID, assignmentEpoch);
    long applied = durable;
    Long firstKnown = knownPutBlockTimes.ceilingKey(durable + 1);
    if (firstKnown != null && completedPutBlockTimes.containsKey(firstKnown)) {
      applied = firstKnown;
    }
    Long nextKnown = knownPutBlockTimes.higherKey(applied);
    while (nextKnown != null && completedPutBlockTimes.containsKey(nextKnown)) {
      applied = nextKnown;
      nextKnown = knownPutBlockTimes.higherKey(applied);
    }
    if (applied > durable) {
      persistBlockCommitSequenceId(applied);
      checkActiveTarget(containerID, assignmentEpoch);
    }
    completedPutBlockTimes.headMap(applied, true).clear();
    knownPutBlockTimes.headMap(applied, true).clear();
    return getDurableBlockCommitSequenceId();
  }

  /**
   * Advances the BCSID of a caught-up closed DR target.
   *
   * <p>The source may have a final BCSID above the latest retained EOF delta
   * because non-EOF PutBlocks advance the source container BCSID without
   * producing user-visible block state for incremental DR. After the source
   * confirms there are no more deltas, the target adopts the source final
   * BCSID for promotion and reports that value as caught-up progress.
   */
  synchronized void advanceFinalBlockCommitSequenceId(long containerID,
      long finalBlockCommitSequenceId, long assignmentEpoch)
      throws IOException {
    checkActiveTarget(containerID, assignmentEpoch);
    if (finalBlockCommitSequenceId > getDurableBlockCommitSequenceId()) {
      persistBlockCommitSequenceId(finalBlockCommitSequenceId);
      checkActiveTarget(containerID, assignmentEpoch);
    }
    clearTransientPutBlockProgressUpTo(finalBlockCommitSequenceId);
  }

  private synchronized void clearTransientPutBlockProgress() {
    completedPutBlockTimes.clear();
    knownPutBlockTimes.clear();
  }

  private synchronized void clearTransientPutBlockProgressUpTo(long bcsId) {
    completedPutBlockTimes.headMap(bcsId, true).clear();
    knownPutBlockTimes.headMap(bcsId, true).clear();
  }

  private long oldestUnrecoveredPutBlockTime(long durable, long sourceBCSID) {
    if (durable >= sourceBCSID) {
      return 0L;
    }
    synchronized (this) {
      for (Map.Entry<Long, Long> entry :
          knownPutBlockTimes.tailMap(durable + 1, true).entrySet()) {
        if (entry.getKey() > sourceBCSID) {
          break;
        }
        if (!completedPutBlockTimes.containsKey(entry.getKey())) {
          return entry.getValue();
        }
      }
    }
    return 0L;
  }

  private static long sourceBlockCommitSequenceId(
      DRContainerDeltaResponseProto response, long durable) {
    if (response.hasSourceBlockCommitSequenceId()) {
      return response.getSourceBlockCommitSequenceId();
    }
    long source = durable;
    for (DRBlockDeltaRecord delta : response.getDeltaList()) {
      source = Math.max(source, delta.getBlockCommitSequenceId());
    }
    return source;
  }

  private static long latestPutBlockTime(
      DRContainerDeltaResponseProto response) {
    long latest = 0L;
    for (DRBlockDeltaRecord delta : response.getDeltaList()) {
      latest = Math.max(latest, delta.getPutBlockTime());
    }
    return latest;
  }

  private synchronized void persistBlockData(BlockData blockData)
      throws IOException {
    KeyValueContainerData containerData = targetContainer.getContainerData();
    BlockID blockID = blockData.getBlockID();
    long localID = blockID.getLocalID();
    try (DBHandle db = BlockUtils.getDB(containerData, containerData.getVolume().getConf())) {
      boolean incrBlockCount = db.getStore().getBlockDataTable()
          .get(containerData.getBlockKey(localID)) == null;
      try (BatchOperation batch = db.getStore().getBatchHandler()
          .initBatchOperation()) {
        db.getStore().getBlockDataTable().putWithBatch(
            batch, containerData.getBlockKey(localID), blockData);
        db.getStore().getMetadataTable().putWithBatch(
            batch, containerData.getBytesUsedKey(),
            containerData.getBytesUsed());
        if (incrBlockCount) {
          db.getStore().getMetadataTable().putWithBatch(
              batch, containerData.getBlockCountKey(),
              containerData.getBlockCount() + 1);
        }
        db.getStore().getBatchHandler().commitBatchOperation(batch);
      }
      if (incrBlockCount) {
        containerData.getStatistics().incrementBlockCount();
      }
    }
  }

  private void persistBlockCommitSequenceId(long bcsId) throws IOException {
    if (bcsId == 0) {
      return;
    }
    KeyValueContainerData containerData = targetContainer.getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData,
        containerData.getVolume().getConf());
         BatchOperation batch = db.getStore().getBatchHandler()
             .initBatchOperation()) {
      db.getStore().getMetadataTable().putWithBatch(
          batch, containerData.getBcsIdKey(), bcsId);
      db.getStore().getBatchHandler().commitBatchOperation(batch);
    }
    targetContainer.updateBlockCommitSequenceId(bcsId);
  }

  static final class ApplyOptions {
    private final Executor applyExecutor;
    private final int applyParallelism;

    ApplyOptions(Executor applyExecutor, int applyParallelism) {
      this.applyExecutor = applyExecutor;
      this.applyParallelism = applyParallelism;
    }

    Executor getApplyExecutor() {
      return applyExecutor;
    }

    int getApplyParallelism() {
      return applyParallelism;
    }
  }

  private static final class DeltaApplyOutcome {
    private final long blockCommitSequenceId;
    private final long putBlockTime;
    private final boolean successful;
    private final long bytesApplied;
    private final long blocksApplied;
    private final String message;
    private final boolean blockUnavailable;

    private DeltaApplyOutcome(long blockCommitSequenceId, long putBlockTime,
        boolean successful, long bytesApplied, long blocksApplied,
        String message, boolean blockUnavailable) {
      this.blockCommitSequenceId = blockCommitSequenceId;
      this.putBlockTime = putBlockTime;
      this.successful = successful;
      this.bytesApplied = bytesApplied;
      this.blocksApplied = blocksApplied;
      this.message = message == null ? "" : message;
      this.blockUnavailable = blockUnavailable;
    }

    static DeltaApplyOutcome applied(DRBlockDeltaRecord delta,
        long bytesApplied, long blocksApplied) {
      return new DeltaApplyOutcome(delta.getBlockCommitSequenceId(),
          delta.getPutBlockTime(), true, bytesApplied, blocksApplied, "", false);
    }

    static DeltaApplyOutcome failed(long blockCommitSequenceId,
        long putBlockTime, String message) {
      return new DeltaApplyOutcome(blockCommitSequenceId, putBlockTime, false,
          0L, 0L, message, false);
    }

    static DeltaApplyOutcome blockUnavailable(long blockCommitSequenceId, long putBlockTime,
        String message) {
      return new DeltaApplyOutcome(blockCommitSequenceId, putBlockTime, false,
          0L, 0L, message, true);
    }

    long getBlockCommitSequenceId() {
      return blockCommitSequenceId;
    }

    long getPutBlockTime() {
      return putBlockTime;
    }

    boolean isSuccessful() {
      return successful;
    }

    long getBytesApplied() {
      return bytesApplied;
    }

    long getBlocksApplied() {
      return blocksApplied;
    }

    String getMessage() {
      return message;
    }
  }

}
