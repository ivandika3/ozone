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

package org.apache.hadoop.ozone.container.replication;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.IntraDatanodeProtocolServiceGrpc.IntraDatanodeProtocolServiceImplBase;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Server;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TestGrpcReplicationClientDR {
  private Server server;
  private GrpcReplicationClient client;

  @AfterEach
  void tearDown() throws Exception {
    if (client != null) {
      client.close();
    }
    if (server != null) {
      server.shutdownNow();
      server.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void pullsOneUnaryDeltaBatch() throws Exception {
    DRContainerDeltaResponseProto expected =
        DRContainerDeltaResponseProto.newBuilder()
            .setContainerID(1L)
            .setSourceBlockCommitSequenceId(7L)
            .build();
    startServer(new IntraDatanodeProtocolServiceImplBase() {
      @Override
      public void getDRContainerDeltaBatch(
          DRContainerDeltaRequestProto request,
          StreamObserver<DRContainerDeltaResponseProto> observer) {
        observer.onNext(expected);
        observer.onCompleted();
      }
    });

    DRContainerDeltaResponseProto response =
        client.getDRContainerDeltaBatch(
            DRContainerDeltaRequestProto.newBuilder()
                .setContainerID(1L)
                .setFromBlockCommitSequenceId(0L)
                .build(),
            5L, TimeUnit.SECONDS);

    assertThat(response).isEqualTo(expected);
  }

  @Test
  void handlerFailureCancelsServerStream() throws Exception {
    CountDownLatch cancelled = new CountDownLatch(1);
    startServer(new IntraDatanodeProtocolServiceImplBase() {
      @Override
      public void fetchDRBlock(DRFetchBlockRequestProto request,
          StreamObserver<DRFetchBlockResponseProto> observer) {
        ((ServerCallStreamObserver<DRFetchBlockResponseProto>)observer)
            .setOnCancelHandler(cancelled::countDown);
        observer.onNext(blockResponse(request, ByteString.EMPTY));
      }
    });

    assertThatThrownBy(() -> client.fetchDRBlock(blockRequest(),
        ignored -> {
          throw new IOException("handler failed");
        }, 5L, TimeUnit.SECONDS))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("handler failed");
    assertThat(cancelled.await(5L, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void classifiesNotFoundAsBlockUnavailable() throws Exception {
    startServer(new IntraDatanodeProtocolServiceImplBase() {
      @Override
      public void fetchDRBlock(DRFetchBlockRequestProto request,
          StreamObserver<DRFetchBlockResponseProto> observer) {
        observer.onError(Status.NOT_FOUND.withDescription("Source block is missing").asRuntimeException());
      }
    });

    assertThatThrownBy(() -> client.fetchDRBlock(blockRequest(), ignored -> { }, 5L, TimeUnit.SECONDS))
        .isInstanceOf(IOException.class)
        .isInstanceOf(DRBlockUnavailableException.class);
  }

  @Test
  void otherGrpcFailuresRemainRetryable() throws Exception {
    startServer(new IntraDatanodeProtocolServiceImplBase() {
      @Override
      public void fetchDRBlock(DRFetchBlockRequestProto request,
          StreamObserver<DRFetchBlockResponseProto> observer) {
        observer.onError(Status.INTERNAL.withDescription("Source block fetch failed").asRuntimeException());
      }
    });

    assertThatThrownBy(() -> client.fetchDRBlock(blockRequest(), ignored -> { }, 5L, TimeUnit.SECONDS))
        .isExactlyInstanceOf(IOException.class);
  }

  @Test
  void receivesMaximumSizeChunk() throws Exception {
    ByteString data = ByteString.copyFrom(
        new byte[OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE]);
    startServer(new IntraDatanodeProtocolServiceImplBase() {
      @Override
      public void fetchDRBlock(DRFetchBlockRequestProto request,
          StreamObserver<DRFetchBlockResponseProto> observer) {
        observer.onNext(blockResponse(request, data));
        observer.onCompleted();
      }
    });
    AtomicInteger received = new AtomicInteger();

    client.fetchDRBlock(blockRequest(), response ->
        received.set(response.getChunk(0).getData().size()),
        30L, TimeUnit.SECONDS);

    assertThat(received).hasValue(OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE);
  }

  private void startServer(IntraDatanodeProtocolServiceImplBase service)
      throws Exception {
    server = NettyServerBuilder.forPort(0)
        .addService(service)
        .build()
        .start();
    OzoneConfiguration conf = new OzoneConfiguration();
    client = GrpcReplicationClient.createForDRReplication("127.0.0.1", server.getPort(),
        new SecurityConfig(conf), null);
  }

  private static DRFetchBlockRequestProto blockRequest() {
    ContainerProtos.DatanodeBlockID blockID =
        ContainerProtos.DatanodeBlockID.newBuilder()
            .setContainerID(1L)
            .setLocalID(2L)
            .setBlockCommitSequenceId(3L)
            .build();
    return DRFetchBlockRequestProto.newBuilder()
        .setContainerID(1L)
        .setAssignmentEpoch(4L)
        .setBlockData(ContainerProtos.BlockData.newBuilder()
            .setBlockID(blockID)
            .setSize(OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE)
            .addChunks(ContainerProtos.ChunkInfo.newBuilder()
                .setChunkName("chunk")
                .setOffset(0L)
                .setLen(OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE)
                .setChecksumData(ContainerProtos.ChecksumData.newBuilder()
                    .setType(ContainerProtos.ChecksumType.NONE)
                    .setBytesPerChecksum(
                        OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE))))
        .build();
  }

  private static DRFetchBlockResponseProto blockResponse(
      DRFetchBlockRequestProto request, ByteString data) {
    return DRFetchBlockResponseProto.newBuilder()
        .setContainerID(request.getContainerID())
        .setAssignmentEpoch(request.getAssignmentEpoch())
        .setBlockID(request.getBlockData().getBlockID())
        .addChunk(ContainerProtos.DRChunkPayloadProto.newBuilder()
            .setBlockID(request.getBlockData().getBlockID())
            .setChunkData(request.getBlockData().getChunks(0))
            .setData(data))
        .setEndOfBlock(true)
        .build();
  }
}
