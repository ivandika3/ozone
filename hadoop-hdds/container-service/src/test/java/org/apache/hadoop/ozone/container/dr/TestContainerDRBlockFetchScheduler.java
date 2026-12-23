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
import static org.mockito.Mockito.mockStatic;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.container.replication.DRBlockResponseHandler;
import org.apache.hadoop.ozone.container.replication.DRBlockUnavailableException;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.util.Time;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class TestContainerDRBlockFetchScheduler {

  @Test
  void allSourcesMustConfirmBlockUnavailability() {
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    List<DatanodeDetails> attempted = new ArrayList<>();
    DRBlockStream stream = (source, request, handler, timeout) -> {
      attempted.add(source);
      throw new DRBlockUnavailableException("Block or container is missing", null);
    };
    ContainerDRBlockFetchScheduler subject = new ContainerDRBlockFetchScheduler(stream, 0L);

    assertThatThrownBy(() -> subject.fetchBlock(Arrays.asList(first, second), first, 1L, 7L,
        blockData(chunk("chunk-1")), new RecordingWriter()))
        .isInstanceOf(DRBlockUnavailableException.class);
    assertThat(attempted).containsExactly(first, second);
  }

  @Test
  void mixedFailuresRemainRetryableInEitherSourceOrder() {
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    for (DatanodeDetails unavailable : Arrays.asList(first, second)) {
      DRBlockStream stream = (source, request, handler, timeout) -> {
        if (source.equals(unavailable)) {
          throw new DRBlockUnavailableException("Block is missing", null);
        }
        throw new IOException("Source timed out");
      };
      ContainerDRBlockFetchScheduler subject = new ContainerDRBlockFetchScheduler(stream, 0L);

      assertThatThrownBy(() -> subject.fetchBlock(Arrays.asList(first, second), first, 1L, 7L,
          blockData(chunk("chunk-1")), new RecordingWriter()))
          .isExactlyInstanceOf(IOException.class);
    }
  }

  @Test
  void availableSourceSucceedsAfterMissingBlock() throws Exception {
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    RecordingStream stream = new RecordingStream() {
      @Override
      public void fetchBlock(DatanodeDetails source, ContainerProtos.DRFetchBlockRequestProto request,
          DRBlockResponseHandler handler, Duration timeout) throws IOException {
        if (source.equals(first)) {
          throw new DRBlockUnavailableException("Block is missing", null);
        }
        super.fetchBlock(source, request, handler, timeout);
      }
    };
    RecordingWriter writer = new RecordingWriter();
    new ContainerDRBlockFetchScheduler(stream, 0L).fetchBlock(Arrays.asList(first, second), first, 1L, 7L,
        blockData(chunk("chunk-1")), writer);

    assertThat(writer.payloads).hasSize(1);
  }

  @Test
  void missingSourcesAreNotAccumulatedAcrossFetchRounds() {
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
    DRBlockStream stream = (source, request, handler, timeout) -> {
      int attempt = attempts.getAndIncrement();
      if (attempt == 1 || attempt == 2) {
        throw new DRBlockUnavailableException("Block is missing", null);
      }
      throw new IOException("Source timed out");
    };
    ContainerDRBlockFetchScheduler subject = new ContainerDRBlockFetchScheduler(stream, 0L);

    for (int round = 0; round < 2; round++) {
      assertThatThrownBy(() -> subject.fetchBlock(Arrays.asList(first, second), first, 1L, 7L,
          blockData(chunk("chunk-1")), new RecordingWriter()))
          .isExactlyInstanceOf(IOException.class);
    }
    assertThat(attempts.get()).isEqualTo(4);
  }

  @Test
  void deadlineBeforeAllSourcesRespondPreventsFallback() {
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    List<DatanodeDetails> attempted = new ArrayList<>();
    DRBlockStream stream = (source, request, handler, timeout) -> {
      attempted.add(source);
      try {
        Thread.sleep(20L);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new IOException(ex);
      }
      throw new DRBlockUnavailableException("Block is missing", null);
    };
    ContainerDRBlockFetchScheduler subject = new ContainerDRBlockFetchScheduler(stream, 0L,
        Duration.ofMillis(10), Duration.ofMillis(10));

    assertThatThrownBy(() -> subject.fetchBlock(Arrays.asList(first, second), first, 1L, 7L,
        blockData(chunk("chunk-1")), new RecordingWriter()))
        .isExactlyInstanceOf(IOException.class)
        .hasMessageContaining("Timed out fetching DR block");
    assertThat(attempted).containsExactly(first);
  }

  @ParameterizedTest
  @ValueSource(longs = {10L, 11L})
  void allSourcesUnavailableAtOrAfterDeadlineStillRequiresFallback(long responseTime) {
    DatanodeDetails first = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails second = MockDatanodeDetails.randomDatanodeDetails();
    List<DatanodeDetails> attempted = new ArrayList<>();
    AtomicLong now = new AtomicLong();
    DRBlockStream stream = (source, request, handler, timeout) -> {
      attempted.add(source);
      if (source.equals(second)) {
        now.set(responseTime);
      }
      throw new DRBlockUnavailableException("Block is missing", null);
    };
    ContainerDRBlockFetchScheduler subject = new ContainerDRBlockFetchScheduler(stream, 0L,
        Duration.ofMillis(10), Duration.ofMillis(10));

    try (MockedStatic<Time> time = mockStatic(Time.class)) {
      time.when(Time::monotonicNow).thenAnswer(invocation -> now.get());

      assertThatThrownBy(() -> subject.fetchBlock(Arrays.asList(first, second), first, 1L, 7L,
          blockData(chunk("chunk-1")), new RecordingWriter()))
          .isInstanceOf(DRBlockUnavailableException.class)
          .hasMessageContaining("All DR block sources are unavailable");
    }
    assertThat(attempted).containsExactly(first, second);
  }

  @Test
  void fetchesOneBlockThroughOneStreamOpen() throws Exception {
    RecordingStream stream = new RecordingStream();
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 16L);
    RecordingWriter writer = new RecordingWriter();
    ContainerProtos.BlockData blockData =
        blockData(chunk("chunk-1"), chunk("chunk-2"), chunk("chunk-3"));

    subject.fetchBlock(Arrays.asList(MockDatanodeDetails.randomDatanodeDetails()),
        null, 1L, 7L, blockData, writer);

    assertThat(writer.payloads).hasSize(3);
    assertThat(stream.openCount).isEqualTo(1);
    assertThat(stream.requests).hasSize(1);
    assertThat(stream.requests.get(0).getBlockData()).isEqualTo(blockData);
    assertThat(stream.requests.get(0).getMaxResponseBytes()).isEqualTo(16L);
  }

  @Test
  void retriesWholeBlockFromNextSourceWhenPreferredSourceFails()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    FailoverStream stream = new FailoverStream();
    stream.failFirstAttempt = true;
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L);
    RecordingWriter writer = new RecordingWriter();

    subject.fetchBlock(Arrays.asList(source1, source2), source1, 1L, 7L,
        blockData(chunk("chunk-1"), chunk("chunk-2")), writer);

    assertThat(writer.payloads).hasSize(2);
    assertThat(stream.sources).containsExactly(source1, source2);
  }

  @Test
  void retriesWholeBlockFromNextSourceWhenPreferredSourceReturnsPartialBlock()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    FailoverStream stream = new FailoverStream();
    stream.returnPartialFirstAttempt = true;
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L);
    RecordingWriter writer = new RecordingWriter();

    subject.fetchBlock(Arrays.asList(source1, source2), source1, 1L, 7L,
        blockData(chunk("chunk-1"), chunk("chunk-2")), writer);

    assertThat(writer.payloads).hasSize(3);
    assertThat(stream.sources).containsExactly(source1, source2);
  }

  @Test
  void retriesWholeBlockFromNextSourceWhenPreferredSourceReturnsReorderedBlock()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    FailoverStream stream = new FailoverStream();
    stream.returnReorderedFirstAttempt = true;
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L);
    RecordingWriter writer = new RecordingWriter();

    subject.fetchBlock(Arrays.asList(source1, source2), source1, 1L, 7L,
        blockData(chunk("chunk-1"), chunk("chunk-2"), chunk("chunk-3")),
        writer);

    assertThat(writer.payloads).hasSize(3);
    assertThat(stream.sources).containsExactly(source1, source2);
  }

  @Test
  void rejectsStreamWithoutEndOfBlock() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    FailoverStream stream = new FailoverStream();
    stream.omitEndOfBlock = true;
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L);

    org.assertj.core.api.Assertions.assertThatThrownBy(() ->
        subject.fetchBlock(Arrays.asList(source), source, 1L, 7L,
            blockData(chunk("chunk-1")), new RecordingWriter()))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("end-of-block");
  }

  @Test
  void releasesUnderlyingBlockStream() {
    RecordingStream stream = new RecordingStream();
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L);
    DRStartTargetContainerReplicationCommand command = command(1L, 7L);

    subject.release(command);

    assertThat(stream.releasedContainerID).isEqualTo(1L);
    assertThat(stream.releasedAssignmentEpoch).isEqualTo(7L);
  }

  @Test
  void passesPerSourceAttemptTimeoutToStream() throws Exception {
    RecordingStream stream = new RecordingStream();
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L,
            Duration.ofSeconds(17), Duration.ofMinutes(1));

    subject.fetchBlock(
        Arrays.asList(MockDatanodeDetails.randomDatanodeDetails()),
        null, 1L, 7L, blockData(chunk("chunk-1")),
        new RecordingWriter());

    assertThat(stream.timeouts).containsExactly(Duration.ofSeconds(17));
  }

  @Test
  void totalTimeoutStopsFurtherSourceAttempts() {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    SlowFailingStream stream = new SlowFailingStream();
    ContainerDRBlockFetchScheduler subject =
        new ContainerDRBlockFetchScheduler(stream, 0L,
            Duration.ofMillis(10), Duration.ofMillis(10));

    assertThatThrownBy(() -> subject.fetchBlock(
        Arrays.asList(source1, source2), source1, 1L, 7L,
        blockData(chunk("chunk-1")), new RecordingWriter()))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("Timed out fetching DR block");
    assertThat(stream.sources).containsExactly(source1);
  }

  private static DRStartTargetContainerReplicationCommand command(
      long containerID, long epoch) {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID, source,
        target, epoch);
  }

  private static ContainerProtos.BlockData blockData(
      ContainerProtos.ChunkInfo... chunks) {
    ContainerProtos.BlockData.Builder builder =
        ContainerProtos.BlockData.newBuilder()
            .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
                .setContainerID(1L)
                .setLocalID(2L)
                .setBlockCommitSequenceId(3L))
            .setSize(chunks.length);
    for (ContainerProtos.ChunkInfo chunk : chunks) {
      builder.addChunks(chunk);
    }
    return builder.build();
  }

  private static ContainerProtos.ChunkInfo chunk(String name) {
    return ContainerProtos.ChunkInfo.newBuilder()
        .setChunkName(name)
        .setOffset(0L)
        .setLen(1L)
        .setChecksumData(ContainerProtos.ChecksumData.newBuilder()
            .setType(ContainerProtos.ChecksumType.NONE)
            .setBytesPerChecksum(1))
        .build();
  }

  private static ContainerProtos.DRFetchBlockResponseProto response(
      ContainerProtos.DRFetchBlockRequestProto request, boolean endOfBlock,
      ContainerProtos.DRChunkPayloadProto... payloads) {
    return ContainerProtos.DRFetchBlockResponseProto.newBuilder()
        .setContainerID(request.getContainerID())
        .setAssignmentEpoch(request.getAssignmentEpoch())
        .setBlockID(request.getBlockData().getBlockID())
        .addAllChunk(Arrays.asList(payloads))
        .setEndOfBlock(endOfBlock)
        .build();
  }

  private static ContainerProtos.DRChunkPayloadProto payload(
      ContainerProtos.BlockData blockData, int index) {
    return ContainerProtos.DRChunkPayloadProto.newBuilder()
        .setBlockID(blockData.getBlockID())
        .setChunkData(blockData.getChunks(index))
        .setData(ByteString.copyFrom(new byte[] {1}))
        .build();
  }

  private static final class RecordingWriter implements ContainerDRBlockPayloadWriter {
    private final List<ContainerProtos.DRChunkPayloadProto> payloads =
        new ArrayList<>();

    @Override
    public void write(ContainerProtos.DRChunkPayloadProto payload) {
      payloads.add(payload);
    }
  }

  private static class RecordingStream implements DRBlockStream {
    private int openCount;
    private long releasedContainerID = -1;
    private long releasedAssignmentEpoch = -1;
    private final List<ContainerProtos.DRFetchBlockRequestProto> requests =
        new ArrayList<>();
    private final List<Duration> timeouts = new ArrayList<>();

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      openCount++;
      requests.add(request);
      timeouts.add(timeout);
      List<ContainerProtos.DRChunkPayloadProto> payloads = new ArrayList<>();
      for (int i = 0; i < request.getBlockData().getChunksCount(); i++) {
        payloads.add(payload(request.getBlockData(), i));
      }
      handler.accept(response(request, true,
          payloads.toArray(new ContainerProtos.DRChunkPayloadProto[0])));
    }

    @Override
    public void release(DRStartTargetContainerReplicationCommand command) {
      releasedContainerID = command.getContainerID();
      releasedAssignmentEpoch = command.getAssignmentEpoch();
    }
  }

  private static final class SlowFailingStream implements DRBlockStream {
    private final List<DatanodeDetails> sources = new ArrayList<>();

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      sources.add(source);
      try {
        Thread.sleep(20L);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new IOException(ex);
      }
      throw new IOException("source timed out");
    }
  }

  private static final class FailoverStream extends RecordingStream {
    private final List<DatanodeDetails> sources = new ArrayList<>();
    private boolean failFirstAttempt;
    private boolean returnPartialFirstAttempt;
    private boolean returnReorderedFirstAttempt;
    private boolean omitEndOfBlock;

    @Override
    public void fetchBlock(DatanodeDetails source,
        ContainerProtos.DRFetchBlockRequestProto request,
        DRBlockResponseHandler handler, Duration timeout) throws IOException {
      sources.add(source);
      if (sources.size() == 1 && failFirstAttempt) {
        throw new IOException("source unavailable");
      }
      ContainerProtos.BlockData blockData = request.getBlockData();
      if (sources.size() == 1 && returnPartialFirstAttempt) {
        handler.accept(response(request, true, payload(blockData, 0)));
        return;
      }
      if (sources.size() == 1 && returnReorderedFirstAttempt) {
        handler.accept(response(request, true, payload(blockData, 1),
            payload(blockData, 0)));
        return;
      }
      List<ContainerProtos.DRChunkPayloadProto> payloads = new ArrayList<>();
      for (int i = 0; i < blockData.getChunksCount(); i++) {
        payloads.add(payload(blockData, i));
      }
      handler.accept(response(request, !omitEndOfBlock,
          payloads.toArray(new ContainerProtos.DRChunkPayloadProto[0])));
    }
  }
}
