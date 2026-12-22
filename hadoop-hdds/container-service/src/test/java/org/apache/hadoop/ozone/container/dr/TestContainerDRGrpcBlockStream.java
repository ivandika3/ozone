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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class TestContainerDRGrpcBlockStream {

  @Test
  void forwardsBlockResponsesFromOneReplicationClient() throws Exception {
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    ArgumentCaptor<ContainerProtos.DRFetchBlockRequestProto> captor =
        ArgumentCaptor.forClass(ContainerProtos.DRFetchBlockRequestProto.class);
    doAnswer(invocation -> {
      invocation.getArgument(1,
          org.apache.hadoop.ozone.container.replication
              .DRBlockResponseHandler.class).accept(response());
      return null;
    }).when(client).fetchDRBlock(captor.capture(),
        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(
            Duration.ofSeconds(5).toMillis()),
        org.mockito.ArgumentMatchers.eq(java.util.concurrent.TimeUnit.MILLISECONDS));
    TestingBlockStream subject = new TestingBlockStream(
        new OzoneConfiguration(), client);
    List<ContainerProtos.DRFetchBlockResponseProto> responses =
        new ArrayList<>();

    subject.fetchBlock(MockDatanodeDetails.randomDatanodeDetails(), request(),
        responses::add, Duration.ofSeconds(5));

    assertThat(responses).containsExactly(response());
    assertThat(captor.getValue()).isEqualTo(request());
    verify(client, never()).forceClose();
    subject.release(command(1L, 7L));
    verify(client).forceClose();
  }

  @Test
  void reusesClientForRepeatedBlocksFromSameSource() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    doAnswer(invocation -> {
      invocation.getArgument(1,
          org.apache.hadoop.ozone.container.replication
              .DRBlockResponseHandler.class).accept(response());
      return null;
    }).when(client).fetchDRBlock(org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong(),
        org.mockito.ArgumentMatchers.any());
    TestingBlockStream subject = new TestingBlockStream(
        new OzoneConfiguration(), client);

    subject.fetchBlock(source, request(), response -> { },
        Duration.ofSeconds(5));
    subject.fetchBlock(source, request(), response -> { },
        Duration.ofSeconds(5));

    assertThat(subject.sources).containsExactly(source);
    verify(client, times(2)).fetchDRBlock(org.mockito.ArgumentMatchers.any(),
        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong(),
        org.mockito.ArgumentMatchers.any());
    verify(client, never()).forceClose();
    subject.release(command(1L, 7L));
    verify(client).forceClose();
  }

  @Test
  void reusesClientAfterIndividualFetchFailure() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    doThrow(new IOException("source failed")).doAnswer(invocation -> {
      invocation.getArgument(1,
          org.apache.hadoop.ozone.container.replication
              .DRBlockResponseHandler.class).accept(response());
      return null;
    }).when(client)
        .fetchDRBlock(org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong(),
            org.mockito.ArgumentMatchers.any());
    TestingBlockStream subject = new TestingBlockStream(
        new OzoneConfiguration(), client);
    List<ContainerProtos.DRFetchBlockResponseProto> responses =
        new ArrayList<>();

    assertThatThrownBy(() -> subject.fetchBlock(source, request(),
        response -> { }, Duration.ofSeconds(5)))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("source failed");
    subject.fetchBlock(source, request(), responses::add,
        Duration.ofSeconds(5));

    assertThat(responses).containsExactly(response());
    assertThat(subject.sources).containsExactly(source);
    verify(client, never()).forceClose();
    subject.release(command(1L, 7L));
    verify(client).forceClose();
  }

  private static DRStartTargetContainerReplicationCommand command(
      long containerID, long epoch) {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID, source,
        target, epoch);
  }

  private static ContainerProtos.DRFetchBlockRequestProto request() {
    return ContainerProtos.DRFetchBlockRequestProto.newBuilder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setBlockData(blockData())
        .build();
  }

  private static ContainerProtos.DRFetchBlockResponseProto response() {
    return ContainerProtos.DRFetchBlockResponseProto.newBuilder()
        .setContainerID(1L)
        .setAssignmentEpoch(7L)
        .setBlockID(blockID())
        .addChunk(payload())
        .setEndOfBlock(true)
        .build();
  }

  private static ContainerProtos.BlockData blockData() {
    return ContainerProtos.BlockData.newBuilder()
        .setBlockID(blockID())
        .setSize(7L)
        .addChunks(chunkInfo())
        .build();
  }

  private static ContainerProtos.DRChunkPayloadProto payload() {
    return ContainerProtos.DRChunkPayloadProto.newBuilder()
        .setBlockID(blockID())
        .setChunkData(chunkInfo())
        .setData(org.apache.ratis.thirdparty.com.google.protobuf.ByteString
            .copyFromUtf8("payload"))
        .build();
  }

  private static ContainerProtos.DatanodeBlockID blockID() {
    return ContainerProtos.DatanodeBlockID.newBuilder()
        .setContainerID(1L)
        .setLocalID(2L)
        .setBlockCommitSequenceId(4L)
        .build();
  }

  private static ContainerProtos.ChunkInfo chunkInfo() {
    return ContainerProtos.ChunkInfo.newBuilder()
        .setChunkName("chunk-1")
        .setOffset(0L)
        .setLen(7L)
        .setChecksumData(ContainerProtos.ChecksumData.newBuilder()
            .setType(ContainerProtos.ChecksumType.NONE)
            .setBytesPerChecksum(7))
        .build();
  }

  private static final class TestingBlockStream
      extends ContainerDRGrpcBlockStream {
    private final List<GrpcReplicationClient> clients;
    private final List<DatanodeDetails> sources = new ArrayList<>();

    private TestingBlockStream(OzoneConfiguration conf,
        GrpcReplicationClient... clients) {
      super(conf, null);
      this.clients = new ArrayList<>(Arrays.asList(clients));
    }

    @Override
    protected GrpcReplicationClient createReplicationClient(
        DatanodeDetails source) throws IOException {
      sources.add(source);
      return clients.remove(0);
    }
  }
}
