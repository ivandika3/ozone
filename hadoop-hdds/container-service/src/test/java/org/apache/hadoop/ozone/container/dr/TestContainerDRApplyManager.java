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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.NavigableMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DatanodeBlockID;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.utils.StorageVolumeUtil;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.RoundRobinVolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.replication.DRBlockResponseHandler;
import org.apache.hadoop.ozone.container.replication.DRBlockUnavailableException;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Tests idempotent target watermark application for DR deltas.
 */
class TestContainerDRApplyManager {
  @TempDir
  private Path tempDir;

  @Test
  void closedTargetTaskRequestsFallbackWhenEverySourceLacksBlock() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    DRBlockStream stream = (source, request, handler, timeout) -> {
      throw new DRBlockUnavailableException(source.equals(first) ? "Block is missing" : "Container is missing", null);
    };
    ContainerDRApplyManager manager = applyManager(target, 3L, new ContainerDRBlockFetchScheduler(stream, 0L));
    ContainerProtos.DRContainerDeltaResponseProto response = response(1L,
        deltaWithBlockData(1L, 3L, 3L, singleChunkBlock(1L, 3L, 3L))).toBuilder()
        .setSourceContainerState(ContainerProtos.ContainerDataProto.State.CLOSED)
        .setSourceFinalBlockCommitSequenceId(3L).build();
    AtomicInteger pulls = new AtomicInteger();
    ContainerDRDeltaPuller puller = (command, watermark) -> {
      if (pulls.incrementAndGet() > 1) {
        throw new IllegalStateException("Missing block should cause fallback without another delta pull");
      }
      return response;
    };
    AtomicReference<String> reason = new AtomicReference<>();
    ContainerDRProgressReporter reporter = (command, durable, source, latest, oldest, state, message) -> {
      assertThat(state).isEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
      assertThat(durable).isZero();
      assertThat(source).isEqualTo(3L);
      assertThat(oldest).isEqualTo(123L);
      reason.set(message);
    };
    DRStartTargetContainerReplicationCommand command = new DRStartTargetContainerReplicationCommand(1L,
        java.util.Arrays.asList(first, second), MockDatanodeDetails.randomDatanodeDetails(), 3L);
    ContainerDRTargetTask task = new ContainerDRTargetTask(command, manager, puller, reporter);

    task.run();

    assertThat(task.getState()).isEqualTo(ContainerDRTargetTask.State.FALLBACK_REQUIRED);
    assertThat(reason.get()).isEqualTo("BLOCK_UNAVAILABLE");
    assertThat(pulls.get()).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(value = ContainerProtos.ContainerDataProto.State.class, names = {"OPEN", "CLOSING", "QUASI_CLOSED"})
  void missingBlockOnUnclosedSourceRemainsRetryable(ContainerProtos.ContainerDataProto.State state) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DRBlockStream stream = (dn, request, handler, timeout) -> {
      throw new DRBlockUnavailableException("Block is missing", null);
    };
    ContainerDRApplyManager manager = applyManager(target, 3L, new ContainerDRBlockFetchScheduler(stream, 0L));
    ContainerProtos.DRContainerDeltaResponseProto response = response(1L,
        deltaWithBlockData(1L, 3L, 3L, singleChunkBlock(1L, 3L, 3L))).toBuilder()
        .setSourceContainerState(state).build();

    ContainerDRApplyResult result = apply(manager, response, source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isZero();
    assertThat(result.isFallbackRequired()).isFalse();
    assertThat(result.getFallbackReason()).isEmpty();
    assertThat(result.getMessage()).contains("All DR block sources are unavailable");
  }

  @Test
  void closedBatchReportsBlockUnavailableDespiteEarlierRetryableFailure() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DRBlockStream stream = (dn, request, handler, timeout) -> {
      if (request.getBlockData().getBlockID().getBlockCommitSequenceId() == 3L) {
        throw new IOException("Source temporarily unreachable");
      }
      throw new DRBlockUnavailableException("Block is missing", null);
    };
    ContainerDRApplyManager manager = applyManager(target, 3L, new ContainerDRBlockFetchScheduler(stream, 0L));
    ContainerProtos.DRContainerDeltaResponseProto response = response(1L,
        deltaWithBlockData(1L, 3L, 3L, singleChunkBlock(1L, 3L, 3L)),
        deltaWithBlockData(1L, 4L, 4L, singleChunkBlock(1L, 4L, 4L))).toBuilder()
        .setSourceContainerState(ContainerProtos.ContainerDataProto.State.CLOSED).build();

    ContainerDRApplyResult result = apply(manager, response, source, 3L);

    assertThat(result.isFallbackRequired()).isTrue();
    assertThat(result.getFallbackReason()).isEqualTo("BLOCK_UNAVAILABLE");
    assertThat(result.getDurableBlockCommitSequenceId()).isZero();
    assertThat(result.getSourceBlockCommitSequenceId()).isEqualTo(4L);
    assertThat(result.getOldestUnrecoveredPutBlockTime()).isEqualTo(123L);
    assertThat(result.getMessage()).contains("All DR block sources are unavailable");
  }

  @Test
  void waitsForParallelAppliesAndPreservesDurablePrefixBeforeFallback() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    CountDownLatch missing = new CountDownLatch(1);
    CountDownLatch pending = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    DRBlockStream stream = (dn, request, handler, timeout) -> {
      long bcsId = request.getBlockData().getBlockID().getBlockCommitSequenceId();
      if (bcsId == 4L) {
        missing.countDown();
        throw new DRBlockUnavailableException("Block is missing", null);
      }
      if (bcsId == 5L) {
        pending.countDown();
        try {
          if (!release.await(5L, TimeUnit.SECONDS)) {
            throw new IOException("Timed out waiting to finish parallel apply");
          }
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          throw new IOException(ex);
        }
      }
      new ZeroBlockStream().fetchBlock(dn, request, handler, timeout);
    };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      ContainerDRApplyManager manager = applyManager(target, 3L, new ContainerDRBlockFetchScheduler(stream, 0L),
          new ContainerDRApplyManager.ApplyOptions(executor, 2));
      ContainerProtos.DRContainerDeltaResponseProto response = response(1L,
          deltaWithBlockData(1L, 3L, 3L, singleChunkBlock(1L, 3L, 3L)),
          deltaWithBlockData(1L, 4L, 4L, singleChunkBlock(1L, 4L, 4L)),
          deltaWithBlockData(1L, 5L, 5L, singleChunkBlock(1L, 5L, 5L))).toBuilder()
          .setSourceContainerState(ContainerProtos.ContainerDataProto.State.CLOSED).build();
      CompletableFuture<ContainerDRApplyResult> result = CompletableFuture.supplyAsync(() -> {
        try {
          return apply(manager, response, source, 3L);
        } catch (IOException ex) {
          throw new java.util.concurrent.CompletionException(ex);
        }
      });

      assertThat(missing.await(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(pending.await(5L, TimeUnit.SECONDS)).isTrue();
      assertThat(result.isDone()).isFalse();
      release.countDown();
      ContainerDRApplyResult applyResult = result.get(5L, TimeUnit.SECONDS);
      assertThat(applyResult.isFallbackRequired()).isTrue();
      assertThat(applyResult.getFallbackReason()).isEqualTo("BLOCK_UNAVAILABLE");
      assertThat(applyResult.getDurableBlockCommitSequenceId()).isEqualTo(3L);
      assertThat(applyResult.getSourceBlockCommitSequenceId()).isEqualTo(5L);
      assertThat(applyResult.getOldestUnrecoveredPutBlockTime()).isEqualTo(123L);
      assertThat(applyResult.getBlocksApplied()).isEqualTo(2L);
      assertThat(applyResult.getMessage()).contains("All DR block sources are unavailable");
      assertThat(manager.getDurableBlockCommitSequenceId()).isEqualTo(3L);
      try (DBHandle db = BlockUtils.getDB(target.getContainerData(), conf)) {
        assertThat(db.getStore().getBlockDataTable().get(target.getContainerData().getBlockKey(5L))).isNotNull();
      }
    } finally {
      release.countDown();
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5L, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void advancesDurableWatermarkToHighestNewBCSID() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerDRApplyManager subject = applyManager(target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L));

    ContainerDRApplyResult result = apply(subject, response(1L,
        deltaWithBlockData(1L, 3L, 3L, singleChunkBlock(1L, 3L, 3L)),
        deltaWithBlockData(1L, 5L, 5L, singleChunkBlock(1L, 5L, 5L)),
        deltaWithBlockData(1L, 4L, 4L, singleChunkBlock(1L, 4L, 4L))),
        source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(5L);
    assertThat(result.isFallbackRequired()).isFalse();
    assertThat(result.getFallbackReason()).isEmpty();
    assertThat(subject.getDurableBlockCommitSequenceId()).isEqualTo(5L);
  }

  @Test
  void doesNotAdvanceDurableWatermarkPastFailedBCSID()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 101L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    SelectiveBlockStream stream = new SelectiveBlockStream(
        java.util.Collections.singleton(4L));
    ContainerDRApplyManager subject = applyManager(
        target,
        3L, new ContainerDRBlockFetchScheduler(stream, 0L), 4);

    ContainerDRApplyResult result = apply(subject, response(101L,
        deltaWithBlockData(101L, 3L, 3L, 300L,
            singleChunkBlock(101L, 3L, 3L)),
        deltaWithBlockData(101L, 4L, 4L, 400L,
            singleChunkBlock(101L, 4L, 4L)),
        deltaWithBlockData(101L, 5L, 5L, 500L,
            singleChunkBlock(101L, 5L, 5L))),
        source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(3L);
    assertThat(result.getSourceBlockCommitSequenceId()).isEqualTo(5L);
    assertThat(result.getOldestUnrecoveredPutBlockTime()).isEqualTo(400L);
    assertThat(subject.getDurableBlockCommitSequenceId()).isEqualTo(3L);
  }

  @Test
  void advancesDurableWatermarkAcrossSparseFullBlockDeltas()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 106L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    SelectiveBlockStream stream = new SelectiveBlockStream(
        java.util.Collections.emptySet());
    ContainerDRApplyManager subject = applyManager(
        target,
        3L, new ContainerDRBlockFetchScheduler(stream, 0L), 4);

    ContainerDRApplyResult result = apply(subject, response(106L,
        deltaWithBlockData(106L, 13L, 13L, 130L,
            singleChunkBlock(106L, 13L, 13L)),
        deltaWithBlockData(106L, 21L, 21L, 210L,
            singleChunkBlock(106L, 21L, 21L)),
        deltaWithBlockData(106L, 34L, 34L, 340L,
            singleChunkBlock(106L, 34L, 34L))),
        source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(34L);
    assertThat(subject.getDurableBlockCommitSequenceId()).isEqualTo(34L);
  }

  @Test
  void doesNotAdvanceSparseWatermarkPastFailedFullBlockDelta()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 107L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    SelectiveBlockStream stream = new SelectiveBlockStream(
        java.util.Collections.singleton(21L));
    ContainerDRApplyManager subject = applyManager(
        target,
        3L, new ContainerDRBlockFetchScheduler(stream, 0L), 4);

    ContainerDRApplyResult result = apply(subject, response(107L,
        deltaWithBlockData(107L, 13L, 13L, 130L,
            singleChunkBlock(107L, 13L, 13L)),
        deltaWithBlockData(107L, 21L, 21L, 210L,
            singleChunkBlock(107L, 21L, 21L)),
        deltaWithBlockData(107L, 34L, 34L, 340L,
            singleChunkBlock(107L, 34L, 34L))),
        source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(13L);
    assertThat(result.getSourceBlockCommitSequenceId()).isEqualTo(34L);
    assertThat(result.getOldestUnrecoveredPutBlockTime()).isEqualTo(210L);
    assertThat(subject.getDurableBlockCommitSequenceId()).isEqualTo(13L);
  }

  @Test
  void rejectsFullBlockDeltaWithIncompleteChunkSnapshot()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 108L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerProtos.BlockData incompleteBlock =
        sizedBlockData(108L, 7L, 12L, 10L,
            chunk("chunk-1", 0L, 5L));
    ContainerDRApplyManager subject = applyManager(
        target,
        3L, new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L));

    ContainerDRApplyResult result = apply(subject, response(108L,
        deltaWithBlockData(108L, 12L, 7L, 120L, incompleteBlock)),
        source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isZero();
    assertThat(result.getOldestUnrecoveredPutBlockTime()).isEqualTo(120L);
    assertThat(result.getMessage()).contains("full block delta");
  }

  @Test
  void finalWatermarkAdvanceClearsTransientPutBlockProgress()
      throws Exception {
    ContainerDRApplyManager subject = applyBatchWithGap();

    assertThat(transientPutBlockProgressSize(subject)).isPositive();

    subject.advanceFinalBlockCommitSequenceId(101L, 10L, 3L);

    assertThat(transientPutBlockProgressSize(subject)).isZero();
  }

  @Test
  void finalBcsidAdvanceUpdatesReplicationWatermark()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 118L);
    ContainerDRApplyManager subject = applyManager(target, 3L, null);

    subject.advanceFinalBlockCommitSequenceId(118L, 10L, 3L);

    assertThat(subject.getDurableBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(target.getContainerData().getBlockCommitSequenceId())
        .isEqualTo(10L);
  }

  @Test
  void releaseClearsTransientPutBlockProgress()
      throws Exception {
    ContainerDRApplyManager subject = applyBatchWithGap();

    assertThat(transientPutBlockProgressSize(subject)).isPositive();

    subject.release(null);

    assertThat(transientPutBlockProgressSize(subject)).isZero();
  }

  @Test
  void reusesCommittedSparseBlockAfterRestart()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 102L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerProtos.BlockData block4 = singleChunkBlock(102L, 4L, 4L);
    ContainerProtos.BlockData block5 = singleChunkBlock(102L, 5L, 5L);
    putCommittedBlock(target, conf, block5);
    target.updateBlockCommitSequenceId(3L);
    SelectiveBlockStream stream = new SelectiveBlockStream(
        java.util.Collections.emptySet());
    ContainerDRApplyManager subject = applyManager(
        target, 3L, new ContainerDRBlockFetchScheduler(stream, 0L), 4);

    ContainerDRApplyResult result = apply(subject, response(102L,
        deltaWithBlockData(102L, 4L, 4L, block4),
        deltaWithBlockData(102L, 5L, 5L, block5)), source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(5L);
    assertThat(stream.requestedLocalIDs).containsExactly(4L);
  }

  @Test
  void appliesLaterPutBlockForSameLocalID()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 103L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerProtos.BlockData oldBlock = singleChunkBlock(103L, 7L, 2L);
    ContainerProtos.BlockData newBlock = singleChunkBlock(103L, 7L, 6L);
    putCommittedBlock(target, conf, oldBlock);
    target.updateBlockCommitSequenceId(2L);
    SelectiveBlockStream stream = new SelectiveBlockStream(
        java.util.Collections.emptySet());
    ContainerDRApplyManager subject = applyManager(
        target, 3L, new ContainerDRBlockFetchScheduler(stream, 0L), 4);

    ContainerDRApplyResult result = apply(subject, response(103L,
        deltaWithBlockData(103L, 6L, 7L, newBlock)), source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(6L);
    assertThat(stream.requestedLocalIDs).containsExactly(7L);
    try (DBHandle db = BlockUtils.getDB(target.getContainerData(), conf)) {
      String blockKey = target.getContainerData().getBlockKey(7L);
      assertThat(db.getStore().getBlockDataTable().get(blockKey)
          .getBlockCommitSequenceId()).isEqualTo(6L);
    }
  }

  @Test
  void failedEarlierPutBlockPreventsLaterSameLocalIDCommit()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 111L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    FailFirstBlockStream stream = new FailFirstBlockStream();
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(stream, 0L), 2);
    ContainerProtos.DRContainerDeltaResponseProto batch = response(111L,
        deltaWithBlockData(111L, 1L, 7L,
            singleChunkBlock(111L, 7L, 1L)),
        deltaWithBlockData(111L, 2L, 7L,
            singleChunkBlock(111L, 7L, 2L)));

    ContainerDRApplyResult first = apply(subject, batch, source, 3L);

    assertThat(first.getDurableBlockCommitSequenceId()).isZero();
    assertThat(stream.fetchCount.get()).isEqualTo(1);

    ContainerDRApplyResult retried = apply(subject, batch, source, 3L);

    assertThat(retried.getDurableBlockCommitSequenceId()).isEqualTo(2L);
    assertThat(stream.fetchCount.get()).isEqualTo(3);
  }

  @Test
  void adjustsBytesUsedWhenLaterPutBlockReplacesSameLocalID()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 104L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerDRBlockFetchScheduler scheduler =
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L);
    ContainerDRApplyManager subject = applyManager(
        target, 3L, scheduler);

    apply(subject, response(104L, deltaWithBlockData(104L, 1L, 7L,
        sizedBlockData(104L, 7L, 1L, 5L,
            chunk("chunk-first", 0L, 5L)))), source, 3L);
    apply(subject, response(104L, deltaWithBlockData(104L, 2L, 7L,
        sizedBlockData(104L, 7L, 2L, 20L,
            chunk("chunk-first", 0L, 5L),
            chunk("chunk-second", 5L, 15L)))), source, 3L);

    assertThat(target.getContainerData().getBytesUsed()).isEqualTo(20L);
    try (DBHandle db = BlockUtils.getDB(target.getContainerData(), conf)) {
      assertThat(db.getStore().getMetadataTable()
          .get(target.getContainerData().getBytesUsedKey())).isEqualTo(20L);
      assertThat(db.getStore().getMetadataTable()
          .get(target.getContainerData().getBlockCountKey())).isEqualTo(1L);
    }
  }

  @Test
  void submitsOnlyApplyParallelismDeltasBeforeEarlierTasksFinish()
      throws Exception {
    long containerID = 115L;
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, containerID);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    RecordingExecutor executor = new RecordingExecutor();
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L),
        new ContainerDRApplyManager.ApplyOptions(executor, 1));
    CompletableFuture<ContainerDRApplyResult> result =
        CompletableFuture.supplyAsync(() -> applyUnchecked(subject,
            response(containerID,
                deltaWithBlockData(containerID, 1L, 1L,
                    singleChunkBlock(containerID, 1L, 1L)),
                deltaWithBlockData(containerID, 2L, 2L,
                    singleChunkBlock(containerID, 2L, 2L)),
                deltaWithBlockData(containerID, 3L, 3L,
                    singleChunkBlock(containerID, 3L, 3L))), source, 3L));

    GenericTestUtils.waitFor(() -> executor.submittedCount() >= 1, 10,
        1000);
    Thread.sleep(50);
    assertThat(executor.submittedCount()).isEqualTo(1);

    executor.runNext();
    GenericTestUtils.waitFor(() -> executor.submittedCount() == 2, 10,
        1000);
    executor.runNext();
    GenericTestUtils.waitFor(() -> executor.submittedCount() == 3, 10,
        1000);
    executor.runNext();

    assertThat(result.get(1, TimeUnit.SECONDS)
        .getDurableBlockCommitSequenceId()).isEqualTo(3L);
  }

  @Test
  void submitsMultipleDeltasWhenApplyParallelismAllowsIt()
      throws Exception {
    long containerID = 116L;
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, containerID);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    RecordingExecutor executor = new RecordingExecutor();
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L),
        new ContainerDRApplyManager.ApplyOptions(executor, 2));
    CompletableFuture<ContainerDRApplyResult> result =
        CompletableFuture.supplyAsync(() -> applyUnchecked(subject,
            response(containerID,
                deltaWithBlockData(containerID, 1L, 1L,
                    singleChunkBlock(containerID, 1L, 1L)),
                deltaWithBlockData(containerID, 2L, 2L,
                    singleChunkBlock(containerID, 2L, 2L)),
                deltaWithBlockData(containerID, 3L, 3L,
                    singleChunkBlock(containerID, 3L, 3L))), source, 3L));

    GenericTestUtils.waitFor(() -> executor.submittedCount() >= 2, 10,
        1000);
    Thread.sleep(50);
    assertThat(executor.submittedCount()).isEqualTo(2);

    executor.runNext();
    GenericTestUtils.waitFor(() -> executor.submittedCount() == 3, 10,
        1000);
    executor.runNext();
    executor.runNext();

    assertThat(result.get(1, TimeUnit.SECONDS)
        .getDurableBlockCommitSequenceId()).isEqualTo(3L);
  }

  @Test
  void queuedSameLocalIDDeltaDoesNotBlockOtherLocalIDs()
      throws Exception {
    long containerID = 117L;
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, containerID);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    RecordingExecutor executor = new RecordingExecutor();
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L),
        new ContainerDRApplyManager.ApplyOptions(executor, 2));
    CompletableFuture<ContainerDRApplyResult> result =
        CompletableFuture.supplyAsync(() -> applyUnchecked(subject,
            response(containerID,
                deltaWithBlockData(containerID, 1L, 7L,
                    singleChunkBlock(containerID, 7L, 1L)),
                deltaWithBlockData(containerID, 2L, 7L,
                    singleChunkBlock(containerID, 7L, 2L)),
                deltaWithBlockData(containerID, 3L, 8L,
                    singleChunkBlock(containerID, 8L, 3L))), source, 3L));

    GenericTestUtils.waitFor(() -> executor.submittedCount() >= 2, 10,
        1000);
    Thread.sleep(50);
    assertThat(executor.submittedCount()).isEqualTo(2);

    executor.runNext();
    GenericTestUtils.waitFor(() -> executor.submittedCount() == 3, 10,
        1000);
    executor.runNext();
    executor.runNext();

    assertThat(result.get(1, TimeUnit.SECONDS)
        .getDurableBlockCommitSequenceId()).isEqualTo(3L);
  }

  @Test
  void doesNotWriteSameLocalIDInParallel()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 105L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    TrackingBlockStream stream = new TrackingBlockStream();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      ContainerDRApplyManager subject = applyManager(
          target,
          3L, new ContainerDRBlockFetchScheduler(stream, 0L),
          new ContainerDRApplyManager.ApplyOptions(executor, 2));

      ContainerDRApplyResult result = apply(subject, response(105L,
          deltaWithBlockData(105L, 1L, 7L,
              singleChunkBlock(105L, 7L, 1L)),
          deltaWithBlockData(105L, 2L, 7L,
              singleChunkBlock(105L, 7L, 2L))), source, 3L);

      assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(2L);
      assertThat(stream.maxActiveLocalIDs.get()).isEqualTo(1);
      assertThat(stream.fetchCount.get()).isEqualTo(2);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void ignoresAlreadyDurableDeltas() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerDRApplyManager subject = applyManager(target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L));

    apply(subject, response(1L,
        deltaWithBlockData(1L, 5L, 5L, singleChunkBlock(1L, 5L, 5L))),
        source, 3L);
    ContainerDRApplyResult result = apply(subject, response(1L,
        deltaWithBlockData(1L, 4L, 4L, singleChunkBlock(1L, 4L, 4L)),
        deltaWithBlockData(1L, 5L, 5L, singleChunkBlock(1L, 5L, 5L))),
        source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(5L);
  }

  @Test
  void persistsReplicationWatermarkAsContainerBcsid() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 1L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    ContainerDRApplyManager subject = applyManager(target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L));

    apply(subject, response(1L,
        deltaWithBlockData(1L, 5L, 5L, singleChunkBlock(1L, 5L, 5L))),
        source, 3L);

    assertThat(target.getContainerData().getBlockCommitSequenceId())
        .isEqualTo(5L);
    assertThat(applyManager(target, 3L, null)
        .getDurableBlockCommitSequenceId()).isEqualTo(5L);
  }

  @Test
  void appliesBlockDataAndDurableWatermarkToTargetContainer()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 99L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    byte[] first = "first".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] second = "second".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    ContainerProtos.BlockData blockData = blockData(99L, 7L, 12L,
        chunk("chunk-1", 0L, first.length),
        chunk("chunk-2", first.length, second.length));
    RecordingBlockStream stream = new RecordingBlockStream(first, second);
    ContainerDRApplyManager subject = new ContainerDRApplyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(stream, 0L),
        org.apache.hadoop.ozone.container.keyvalue.impl.ChunkManagerFactory
            .createChunkManager(conf, null, null),
            new ContainerDRApplyManager.ApplyOptions(Runnable::run, 1));

    ContainerDRApplyResult result = apply(subject, response(99L,
        deltaWithBlockData(99L, 12L, 7L, blockData)), source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(subject.getDurableBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(target.getContainerData().getBytesUsed())
        .isEqualTo(first.length + second.length);
    try (DBHandle db = BlockUtils.getDB(target.getContainerData(), conf)) {
      String blockKey = target.getContainerData().getBlockKey(7L);
      assertThat(db.getStore().getBlockDataTable().get(blockKey)).isNotNull();
    }
  }

  @Test
  void appliesBlockDataThroughBlockStreamWithoutUnaryFetch()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 100L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    byte[] first = "first".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] second = "second".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    ContainerProtos.BlockData blockData = blockData(100L, 8L, 13L,
        chunk("chunk-1", 0L, first.length),
        chunk("chunk-2", first.length, second.length));
    RecordingBlockStream stream = new RecordingBlockStream(first, second);
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(stream, 0L));

    ContainerDRApplyResult result = apply(subject, response(100L,
        deltaWithBlockData(100L, 13L, 8L, blockData)), source, 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(13L);
    assertThat(stream.openCount).isEqualTo(1);
    assertThat(stream.requestedChunks).hasSize(2);
    assertThat(target.getContainerData().getBytesUsed())
        .isEqualTo(first.length + second.length);
  }

  @Test
  void retriesPartialBlockFromNextSourceWithProductionWriter()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 110L);
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    byte[] first = "first".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] second = "second".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    ContainerProtos.BlockData blockData = blockData(110L, 8L, 13L,
        chunk("chunk-1", 0L, first.length),
        chunk("chunk-2", first.length, second.length));
    PartialThenCompleteBlockStream stream =
        new PartialThenCompleteBlockStream(first, second);
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(stream, 0L));

    ContainerDRApplyResult result = subject.apply(response(110L,
        deltaWithBlockData(110L, 13L, 8L, blockData)), source1,
        java.util.Arrays.asList(source1, source2), 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isEqualTo(13L);
    assertThat(stream.sources).containsExactly(source1, source2);
    assertThat(target.getContainerData().getBytesUsed())
        .isEqualTo(first.length + second.length);
  }

  @Test
  void abortsChunkWriteWhenAllBlockSourcesFail() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 112L);
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager
        chunkManager = mock(
            org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager
                .class);
    ContainerProtos.BlockData blockData =
        singleChunkBlock(112L, 9L, 14L);
    ContainerDRApplyManager subject = new ContainerDRApplyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(
            new AlwaysPartialFailBlockStream(), 0L),
        chunkManager,
        new ContainerDRApplyManager.ApplyOptions(Runnable::run, 1));

    ContainerDRApplyResult result = subject.apply(response(112L,
        deltaWithBlockData(112L, 14L, 9L, blockData)), source1,
        java.util.Arrays.asList(source1, source2), 3L);

    assertThat(result.getDurableBlockCommitSequenceId()).isZero();
    verify(chunkManager).abortWriteChunks(
        org.mockito.ArgumentMatchers.eq(target), any(BlockData.class));
  }

  @Test
  void abortsChunkWriteWhenAssignmentIsCancelledBeforeFinish()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 113L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager
        chunkManager = mock(
            org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager
                .class);
    AtomicReference<ContainerDRApplyManager> manager = new AtomicReference<>();
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(113L, source,
            MockDatanodeDetails.randomDatanodeDetails(), 3L);
    ContainerDRApplyManager subject = new ContainerDRApplyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(
            new CompleteThenRunBlockStream(
                () -> manager.get().cancel(command)), 0L),
        chunkManager,
        new ContainerDRApplyManager.ApplyOptions(Runnable::run, 1));
    manager.set(subject);
    ContainerProtos.BlockData blockData =
        singleChunkBlock(113L, 9L, 14L);

    assertThatThrownBy(() -> subject.apply(response(113L,
        deltaWithBlockData(113L, 14L, 9L, blockData)), source,
        java.util.Collections.singletonList(source), 3L))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("Cancelled DR assignment");
    verify(chunkManager).abortWriteChunks(
        org.mockito.ArgumentMatchers.eq(target), any(BlockData.class));
  }

  @Test
  void cancellationAfterBlockMetadataCommitDoesNotAdvanceWatermark()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 114L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    AtomicReference<ContainerDRApplyManager> manager = new AtomicReference<>();
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(114L, source,
            MockDatanodeDetails.randomDatanodeDetails(), 3L);
    Executor cancelAfterApply = task -> {
      task.run();
      manager.get().cancel(command);
    };
    ContainerDRApplyManager subject = applyManager(
        target, 3L,
        new ContainerDRBlockFetchScheduler(new ZeroBlockStream(), 0L),
        new ContainerDRApplyManager.ApplyOptions(cancelAfterApply, 1));
    manager.set(subject);

    assertThatThrownBy(() -> apply(subject, response(114L,
        deltaWithBlockData(114L, 14L, 9L,
            singleChunkBlock(114L, 9L, 14L))), source, 3L))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("Cancelled DR assignment");

    assertThat(subject.getDurableBlockCommitSequenceId()).isZero();
    try (DBHandle db = BlockUtils.getDB(target.getContainerData(), conf)) {
      BlockData committed = db.getStore().getBlockDataTable()
          .get(target.getContainerData().getBlockKey(9L));
      assertThat(committed).isNotNull();
      assertThat(committed.getBlockCommitSequenceId()).isEqualTo(14L);
    }
  }

  @Test
  void usesInjectedChunkManager() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 109L);
    org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager
        chunkManager =
        org.apache.hadoop.ozone.container.keyvalue.impl.ChunkManagerFactory
            .createChunkManager(conf, null, null);

    ContainerDRApplyManager subject = new ContainerDRApplyManager(
        target, 3L, null, chunkManager,
        new ContainerDRApplyManager.ApplyOptions(Runnable::run, 1));

    Object configuredChunkManager =
        FieldUtils.readField(subject, "chunkManager", true);
    assertThat(configuredChunkManager).isSameAs(chunkManager);
  }

  private static ContainerDRApplyResult apply(ContainerDRApplyManager subject,
      ContainerProtos.DRContainerDeltaResponseProto response) {
    try {
      return subject.apply(response, null, java.util.Collections.emptyList(),
          0L);
    } catch (IOException ex) {
      throw new IllegalStateException(ex);
    }
  }

  private static ContainerDRApplyResult apply(ContainerDRApplyManager subject,
      ContainerProtos.DRContainerDeltaResponseProto response,
      DatanodeDetails source, long assignmentEpoch) throws IOException {
    return subject.apply(response, source,
        source == null ? java.util.Collections.emptyList() :
            java.util.Collections.singletonList(source), assignmentEpoch);
  }

  private static ContainerDRApplyResult applyUnchecked(
      ContainerDRApplyManager subject,
      ContainerProtos.DRContainerDeltaResponseProto response,
      DatanodeDetails source, long assignmentEpoch) {
    try {
      return apply(subject, response, source, assignmentEpoch);
    } catch (IOException ex) {
      throw new IllegalStateException(ex);
    }
  }

  private static ContainerDRApplyManager applyManager(
      KeyValueContainer target, long activeAssignmentEpoch,
      ContainerDRBlockFetchScheduler scheduler) {
    return applyManager(target, activeAssignmentEpoch, scheduler,
        new ContainerDRApplyManager.ApplyOptions(null, 1));
  }

  private static ContainerDRApplyManager applyManager(
      KeyValueContainer target, long activeAssignmentEpoch,
      ContainerDRBlockFetchScheduler scheduler,
      ContainerDRApplyManager.ApplyOptions options) {
    return new ContainerDRApplyManager(target, activeAssignmentEpoch,
        scheduler, org.apache.hadoop.ozone.container.keyvalue.impl.ChunkManagerFactory
                .createChunkManager(
                    target.getContainerData().getVolume().getConf(), null,
                    null), options);
  }

  private static ContainerDRApplyManager applyManager(
      KeyValueContainer target, long activeAssignmentEpoch,
      ContainerDRBlockFetchScheduler scheduler, int applyParallelism) {
    return applyManager(target, activeAssignmentEpoch,
        scheduler, new ContainerDRApplyManager.ApplyOptions(null,
            applyParallelism));
  }

  private static ContainerProtos.DRContainerDeltaResponseProto response(
      long containerID, ContainerProtos.DRBlockDeltaRecord... deltas) {
    ContainerProtos.DRContainerDeltaResponseProto.Builder builder =
        ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
            .setContainerID(containerID);
    long sourceBcsId = 0L;
    for (ContainerProtos.DRBlockDeltaRecord delta : deltas) {
      builder.addDelta(delta);
      sourceBcsId = Math.max(sourceBcsId, delta.getBlockCommitSequenceId());
    }
    if (sourceBcsId > 0) {
      builder.setSourceBlockCommitSequenceId(sourceBcsId);
    }
    return builder.build();
  }

  private static ContainerProtos.DRBlockDeltaRecord delta(long containerID,
      long bcsId) {
    return delta(containerID, bcsId, bcsId);
  }

  private static ContainerProtos.DRBlockDeltaRecord delta(long containerID,
      long bcsId, long localID) {
    return ContainerProtos.DRBlockDeltaRecord.newBuilder()
        .setContainerID(containerID)
        .setBlockCommitSequenceId(bcsId)
        .setLocalID(localID)
        .setCommittedLength(1024L)
        .setPutBlockTime(123L)
        .setBlockData(org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData.newBuilder()
            .setBlockID(DatanodeBlockID.newBuilder()
                .setContainerID(containerID)
                .setLocalID(localID))
            .build())
        .build();
  }

  private static ContainerProtos.DRBlockDeltaRecord deltaWithBlockData(
      long containerID, long bcsId, long localID,
      ContainerProtos.BlockData blockData) {
    return deltaWithBlockData(containerID, bcsId, localID, 123L, blockData);
  }

  private static ContainerProtos.DRBlockDeltaRecord deltaWithBlockData(
      long containerID, long bcsId, long localID, long putBlockTime,
      ContainerProtos.BlockData blockData) {
    return ContainerProtos.DRBlockDeltaRecord.newBuilder()
        .setContainerID(containerID)
        .setBlockCommitSequenceId(bcsId)
        .setLocalID(localID)
        .setCommittedLength(blockData.getSize())
        .setPutBlockTime(putBlockTime)
        .setBlockData(blockData)
        .build();
  }

  private ContainerDRApplyManager applyBatchWithGap()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer target = createTargetContainer(conf, 101L);
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    SelectiveBlockStream stream = new SelectiveBlockStream(
        java.util.Collections.singleton(4L));
    ContainerDRApplyManager subject = applyManager(
        target,
        3L, new ContainerDRBlockFetchScheduler(stream, 0L), 4);

    apply(subject, response(101L,
        deltaWithBlockData(101L, 3L, 3L, 300L,
            singleChunkBlock(101L, 3L, 3L)),
        deltaWithBlockData(101L, 4L, 4L, 400L,
            singleChunkBlock(101L, 4L, 4L)),
        deltaWithBlockData(101L, 5L, 5L, 500L,
            singleChunkBlock(101L, 5L, 5L))),
        source, 3L);
    return subject;
  }

  private static int transientPutBlockProgressSize(
      ContainerDRApplyManager subject)
      throws Exception {
    NavigableMap<?, ?> completed = (NavigableMap<?, ?>) FieldUtils.readField(subject, "completedPutBlockTimes", true);
    NavigableMap<?, ?> known = (NavigableMap<?, ?>) FieldUtils.readField(subject, "knownPutBlockTimes", true);
    return completed.size() + known.size();
  }

  private static ContainerProtos.BlockData blockData(long containerID,
      long localID, long bcsId, ContainerProtos.ChunkInfo... chunks) {
    ContainerProtos.BlockData.Builder builder =
        ContainerProtos.BlockData.newBuilder()
            .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
                .setContainerID(containerID)
                .setLocalID(localID)
                .setBlockCommitSequenceId(bcsId))
            .setSize(11L);
    for (ContainerProtos.ChunkInfo chunk : chunks) {
      builder.addChunks(chunk);
    }
    return builder.build();
  }

  private static ContainerProtos.BlockData singleChunkBlock(long containerID,
      long localID, long bcsId) {
    byte[] name = ("chunk-" + localID).getBytes(
        java.nio.charset.StandardCharsets.UTF_8);
    return ContainerProtos.BlockData.newBuilder()
        .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
            .setContainerID(containerID)
            .setLocalID(localID)
            .setBlockCommitSequenceId(bcsId))
        .setSize(name.length)
        .addChunks(chunk("chunk-" + localID, 0L, name.length))
        .build();
  }

  private static ContainerProtos.BlockData sizedBlockData(
      long containerID, long localID, long bcsId, long size,
      ContainerProtos.ChunkInfo... chunks) {
    ContainerProtos.BlockData.Builder builder =
        ContainerProtos.BlockData.newBuilder()
        .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
            .setContainerID(containerID)
            .setLocalID(localID)
            .setBlockCommitSequenceId(bcsId))
        .setSize(size);
    for (ContainerProtos.ChunkInfo chunk : chunks) {
      builder.addChunks(chunk);
    }
    return builder.build();
  }

  private static void putCommittedBlock(KeyValueContainer target,
      OzoneConfiguration conf, ContainerProtos.BlockData blockData)
      throws IOException {
    BlockData decoded = BlockData.getFromProtoBuf(blockData);
    try (DBHandle db = BlockUtils.getDB(target.getContainerData(), conf)) {
      db.getStore().getBlockDataTable().put(
          target.getContainerData().getBlockKey(decoded.getLocalID()),
          decoded);
    }
  }

  private static ContainerProtos.ChunkInfo chunk(String name, long offset,
      long len) {
    return ContainerProtos.ChunkInfo.newBuilder()
        .setChunkName(name)
        .setOffset(offset)
        .setLen(len)
        .setChecksumData(ContainerProtos.ChecksumData.newBuilder()
            .setType(ContainerProtos.ChecksumType.NONE)
            .setBytesPerChecksum((int)len))
        .build();
  }

  private KeyValueContainer createTargetContainer(OzoneConfiguration conf,
      long containerID) throws IOException {
    HddsVolume volume = new HddsVolume.Builder(
        Files.createDirectory(tempDir.resolve("volume")).toString())
        .conf(conf)
        .build();
    MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    when(volumeSet.getVolumesList()).thenReturn(java.util.Collections
        .singletonList(volume));
    StorageVolumeUtil.getHddsVolumesList(volumeSet.getVolumesList())
        .forEach(hddsVolume -> hddsVolume.setDbParentDir(tempDir.toFile()));
    RoundRobinVolumeChoosingPolicy policy =
        mock(RoundRobinVolumeChoosingPolicy.class);
    when(policy.chooseVolume(any(), anyLong()))
        .thenReturn(volume);
    KeyValueContainerData data = new KeyValueContainerData(containerID,
        ContainerLayoutVersion.FILE_PER_BLOCK, 1024L * 1024L,
        UUID.randomUUID().toString(), UUID.randomUUID().toString());
    data.setDrReplica(true);
    data.setDrAssignmentEpoch(3L);
    KeyValueContainer container = new KeyValueContainer(data, conf);
    container.create(volumeSet, policy, OzoneConsts.OZONE);
    return container;
  }

  private static ContainerProtos.DRFetchBlockResponseProto blockResponse(
      ContainerProtos.DRFetchBlockRequestProto request, boolean endOfBlock,
      java.util.List<ContainerProtos.DRChunkPayloadProto> payloads) {
    return ContainerProtos.DRFetchBlockResponseProto.newBuilder()
        .setContainerID(request.getContainerID())
        .setAssignmentEpoch(request.getAssignmentEpoch())
        .setBlockID(request.getBlockData().getBlockID())
        .addAllChunk(payloads)
        .setEndOfBlock(endOfBlock)
        .build();
  }

  private static final class RecordingBlockStream implements DRBlockStream {
    private final byte[] first;
    private final byte[] second;
    private int openCount;
    private final java.util.List<ContainerProtos.ChunkInfo>
        requestedChunks = new java.util.ArrayList<>();

    private RecordingBlockStream(byte[] first, byte[] second) {
      this.first = first;
      this.second = second;
    }

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      openCount++;
      requestedChunks.addAll(request.getBlockData().getChunksList());
      java.util.List<ContainerProtos.DRChunkPayloadProto> responses =
          new java.util.ArrayList<>();
      for (ContainerProtos.ChunkInfo chunk : request.getBlockData()
          .getChunksList()) {
        byte[] data = "chunk-1".equals(chunk.getChunkName()) ?
            first : second;
        responses.add(ContainerProtos.DRChunkPayloadProto.newBuilder()
            .setBlockID(request.getBlockData().getBlockID())
            .setChunkData(chunk)
            .setData(org.apache.ratis.thirdparty.com.google.protobuf
                .ByteString.copyFrom(data))
            .build());
      }
      handler.accept(blockResponse(request, true, responses));
    }
  }

  private static final class PartialThenCompleteBlockStream
      implements DRBlockStream {
    private final byte[] first;
    private final byte[] second;
    private final java.util.List<DatanodeDetails> sources =
        new java.util.ArrayList<>();

    private PartialThenCompleteBlockStream(byte[] first, byte[] second) {
      this.first = first;
      this.second = second;
    }

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      sources.add(source);
      ContainerProtos.BlockData blockData = request.getBlockData();
      java.util.List<ContainerProtos.DRChunkPayloadProto> payloads =
          new java.util.ArrayList<>();
      payloads.add(payload(blockData, 0, first));
      if (sources.size() > 1) {
        payloads.add(payload(blockData, 1, second));
      }
      handler.accept(blockResponse(request, true, payloads));
    }

    private static ContainerProtos.DRChunkPayloadProto payload(
        ContainerProtos.BlockData blockData, int index, byte[] data) {
      return ContainerProtos.DRChunkPayloadProto.newBuilder()
          .setBlockID(blockData.getBlockID())
          .setChunkData(blockData.getChunks(index))
          .setData(org.apache.ratis.thirdparty.com.google.protobuf.ByteString
              .copyFrom(data))
          .build();
    }
  }

  private static final class ZeroBlockStream implements DRBlockStream {
    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      java.util.List<ContainerProtos.DRChunkPayloadProto> responses =
          new java.util.ArrayList<>();
      for (ContainerProtos.ChunkInfo chunk : request.getBlockData()
          .getChunksList()) {
        responses.add(ContainerProtos.DRChunkPayloadProto.newBuilder()
            .setBlockID(request.getBlockData().getBlockID())
            .setChunkData(chunk)
            .setData(org.apache.ratis.thirdparty.com.google.protobuf
                .ByteString.copyFrom(new byte[
                    (int)chunk.getLen()]))
            .build());
      }
      handler.accept(blockResponse(request, true, responses));
    }
  }

  private static final class AlwaysPartialFailBlockStream
      implements DRBlockStream {
    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      ContainerProtos.ChunkInfo chunk = request.getBlockData().getChunks(0);
      handler.accept(blockResponse(request, false,
          java.util.Collections.singletonList(
              ContainerProtos.DRChunkPayloadProto.newBuilder()
                  .setBlockID(request.getBlockData().getBlockID())
                  .setChunkData(chunk)
                  .setData(org.apache.ratis.thirdparty.com.google.protobuf
                      .ByteString.copyFrom(chunk.getChunkName().getBytes(
                          java.nio.charset.StandardCharsets.UTF_8)))
                  .build())));
      throw new IOException("source failed after partial write");
    }
  }

  private static final class CompleteThenRunBlockStream
      implements DRBlockStream {
    private final Runnable afterWrite;

    private CompleteThenRunBlockStream(Runnable afterWrite) {
      this.afterWrite = afterWrite;
    }

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      ContainerProtos.ChunkInfo chunk = request.getBlockData().getChunks(0);
      handler.accept(blockResponse(request, true,
          java.util.Collections.singletonList(
              ContainerProtos.DRChunkPayloadProto.newBuilder()
                  .setBlockID(request.getBlockData().getBlockID())
                  .setChunkData(chunk)
                  .setData(org.apache.ratis.thirdparty.com.google.protobuf
                      .ByteString.copyFrom(chunk.getChunkName().getBytes(
                          java.nio.charset.StandardCharsets.UTF_8)))
                  .build())));
      afterWrite.run();
    }
  }

  private static final class SelectiveBlockStream implements DRBlockStream {
    private final java.util.Set<Long> failedLocalIDs;
    private final java.util.List<Long> requestedLocalIDs =
        new java.util.ArrayList<>();

    private SelectiveBlockStream(java.util.Set<Long> failedLocalIDs) {
      this.failedLocalIDs = failedLocalIDs;
    }

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout)
        throws IOException {
      long localID = request.getBlockData().getBlockID().getLocalID();
      requestedLocalIDs.add(localID);
      if (failedLocalIDs.contains(localID)) {
        throw new IOException("failed localID " + localID);
      }
      java.util.List<ContainerProtos.DRChunkPayloadProto> responses =
          new java.util.ArrayList<>();
      for (ContainerProtos.ChunkInfo chunk : request.getBlockData()
          .getChunksList()) {
        byte[] data = chunk.getChunkName().getBytes(
            java.nio.charset.StandardCharsets.UTF_8);
        responses.add(ContainerProtos.DRChunkPayloadProto.newBuilder()
            .setBlockID(request.getBlockData().getBlockID())
            .setChunkData(chunk)
            .setData(org.apache.ratis.thirdparty.com.google.protobuf
                .ByteString.copyFrom(data))
            .build());
      }
      handler.accept(blockResponse(request, true, responses));
    }
  }

  private static final class FailFirstBlockStream implements DRBlockStream {
    private final AtomicInteger fetchCount = new AtomicInteger();

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      if (fetchCount.incrementAndGet() == 1) {
        throw new IOException("first fetch failed");
      }
      java.util.List<ContainerProtos.DRChunkPayloadProto> responses =
          new java.util.ArrayList<>();
      for (ContainerProtos.ChunkInfo chunk : request.getBlockData()
          .getChunksList()) {
        responses.add(ContainerProtos.DRChunkPayloadProto.newBuilder()
            .setBlockID(request.getBlockData().getBlockID())
            .setChunkData(chunk)
            .setData(org.apache.ratis.thirdparty.com.google.protobuf
                .ByteString.copyFrom(chunk.getChunkName().getBytes(
                    java.nio.charset.StandardCharsets.UTF_8)))
            .build());
      }
      handler.accept(blockResponse(request, true, responses));
    }
  }

  private static final class TrackingBlockStream implements DRBlockStream {
    private final AtomicInteger activeLocalIDs = new AtomicInteger();
    private final AtomicInteger maxActiveLocalIDs = new AtomicInteger();
    private final AtomicInteger fetchCount = new AtomicInteger();

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout)
        throws IOException {
      fetchCount.incrementAndGet();
      int active = activeLocalIDs.incrementAndGet();
      maxActiveLocalIDs.accumulateAndGet(active, Math::max);
      try {
        TimeUnit.MILLISECONDS.sleep(100);
        java.util.List<ContainerProtos.DRChunkPayloadProto> responses =
            new java.util.ArrayList<>();
        for (ContainerProtos.ChunkInfo chunk : request.getBlockData()
            .getChunksList()) {
          byte[] data = chunk.getChunkName().getBytes(
              java.nio.charset.StandardCharsets.UTF_8);
          responses.add(ContainerProtos.DRChunkPayloadProto.newBuilder()
              .setBlockID(request.getBlockData().getBlockID())
              .setChunkData(chunk)
              .setData(org.apache.ratis.thirdparty.com.google.protobuf
                  .ByteString.copyFrom(data))
              .build());
        }
        handler.accept(blockResponse(request, true, responses));
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while tracking block fetch", ex);
      } finally {
        activeLocalIDs.decrementAndGet();
      }
    }
  }

  private static final class RecordingExecutor implements Executor {
    private final BlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
    private final AtomicInteger submitted = new AtomicInteger();

    @Override
    public void execute(Runnable command) {
      submitted.incrementAndGet();
      tasks.add(command);
    }

    private int submittedCount() {
      return submitted.get();
    }

    private void runNext() throws InterruptedException {
      Runnable task = tasks.poll(1, TimeUnit.SECONDS);
      assertThat(task).isNotNull();
      task.run();
    }
  }
}
