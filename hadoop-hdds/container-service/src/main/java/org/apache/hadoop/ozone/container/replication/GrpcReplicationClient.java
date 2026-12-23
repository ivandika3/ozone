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

import java.io.IOException;
import java.util.Iterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerChecksumRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerChecksumResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.SendContainerRequest;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.SendContainerResponse;
import org.apache.hadoop.hdds.protocol.datanode.proto.IntraDatanodeProtocolServiceGrpc;
import org.apache.hadoop.hdds.protocol.datanode.proto.IntraDatanodeProtocolServiceGrpc.IntraDatanodeProtocolServiceBlockingStub;
import org.apache.hadoop.hdds.protocol.datanode.proto.IntraDatanodeProtocolServiceGrpc.IntraDatanodeProtocolServiceStub;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.dr.ContainerDRReplicationConfig;
import org.apache.ratis.thirdparty.io.grpc.Context;
import org.apache.ratis.thirdparty.io.grpc.ManagedChannel;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.netty.GrpcSslContexts;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelBuilder;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.ClientAuth;
import org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContextBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Client to push container data to another datanode, and to pull DR deltas and blocks from another datanode via gRPC.
 */
public class GrpcReplicationClient implements AutoCloseable {

  private static final Logger LOG =
      LoggerFactory.getLogger(GrpcReplicationClient.class);

  private static final AtomicBoolean GRPC_CLIENT_STACK_INITIALIZED = new AtomicBoolean();

  private final ManagedChannel channel;

  private final IntraDatanodeProtocolServiceStub client;

  private final IntraDatanodeProtocolServiceBlockingStub blockingClient;

  private final AtomicBoolean closed = new AtomicBoolean();
  private final String debugString;

  public GrpcReplicationClient(
      String host, int port,
      SecurityConfig secConfig, CertificateClient certClient)
      throws IOException {
    this(host, port, secConfig, certClient, OzoneConsts.OZONE_SCM_CHUNK_MAX_SIZE);
  }

  public static GrpcReplicationClient createForDRReplication(String host, int port, SecurityConfig secConfig,
      CertificateClient certClient) throws IOException {
    return new GrpcReplicationClient(host, port, secConfig, certClient,
        (int) ContainerDRReplicationConfig.MAX_GRPC_RESPONSE_BYTES);
  }

  private GrpcReplicationClient(
      String host, int port,
      SecurityConfig secConfig, CertificateClient certClient,
      int maxInboundMessageSize)
      throws IOException {
    NettyChannelBuilder channelBuilder =
        NettyChannelBuilder.forAddress(host, port)
            .usePlaintext()
            .maxInboundMessageSize(maxInboundMessageSize)
            .proxyDetector(uri -> null);

    if (secConfig.isSecurityEnabled() && secConfig.isGrpcTlsEnabled()) {
      channelBuilder.useTransportSecurity();

      SslContextBuilder sslContextBuilder = GrpcSslContexts.forClient();
      if (certClient != null) {
        sslContextBuilder
            .trustManager(certClient.getTrustManager())
            .clientAuth(ClientAuth.REQUIRE)
            .keyManager(certClient.getKeyManager());
      }
      if (secConfig.useTestCert()) {
        channelBuilder.overrideAuthority("localhost");
      }
      channelBuilder.sslContext(sslContextBuilder.build());
    }
    channel = channelBuilder.build();
    client = IntraDatanodeProtocolServiceGrpc.newStub(channel);
    blockingClient = IntraDatanodeProtocolServiceGrpc.newBlockingStub(channel);
    debugString = getClass().getSimpleName()
        + "{" + host + ":" + port + "}"
        + "@" + Integer.toHexString(hashCode());
    LOG.debug("{}: created", this);
  }

  /**
   * Initialize the gRPC client stack once, so that the first DR request does not pay the class loading cost.
   */
  public static void initializeClientStack() {
    if (!GRPC_CLIENT_STACK_INITIALIZED.compareAndSet(false, true)) {
      return;
    }
    ManagedChannel warmupChannel = NettyChannelBuilder
        .forAddress("127.0.0.1", 0)
        .usePlaintext()
        .build();
    try {
      IntraDatanodeProtocolServiceGrpc.newStub(warmupChannel);
      IntraDatanodeProtocolServiceGrpc.newBlockingStub(warmupChannel);
    } finally {
      warmupChannel.shutdownNow();
    }
  }

  public StreamObserver<SendContainerRequest> upload(
      StreamObserver<SendContainerResponse> responseObserver) {
    return client.upload(responseObserver);
  }

  public DRContainerDeltaResponseProto getDRContainerDeltaBatch(
      DRContainerDeltaRequestProto request, long timeout, TimeUnit unit)
      throws IOException {
    try {
      return withBlockingDeadline(timeout, unit).getDRContainerDeltaBatch(request);
    } catch (StatusRuntimeException ex) {
      throw new IOException("Failed to pull DR deltas for container " +
          request.getContainerID(), ex);
    }
  }

  public void fetchDRBlock(DRFetchBlockRequestProto request,
      DRBlockResponseHandler handler, long timeout, TimeUnit unit)
      throws IOException {
    Context.CancellableContext context = Context.current().withCancellation();
    Throwable failure = null;
    try {
      context.call(() -> {
        Iterator<DRFetchBlockResponseProto> responses =
            withBlockingDeadline(timeout, unit).fetchDRBlock(request);
        while (responses.hasNext()) {
          handler.accept(responses.next());
        }
        return null;
      });
    } catch (IOException ex) {
      failure = ex;
      throw ex;
    } catch (StatusRuntimeException ex) {
      failure = ex;
      if (ex.getStatus().getCode() == Status.Code.NOT_FOUND) {
        throw new DRBlockUnavailableException("Source cannot supply DR block for container " +
            request.getContainerID() + " localID " + request.getBlockData().getBlockID().getLocalID(), ex);
      }
      throw new IOException("Failed to fetch DR block for container " +
          request.getContainerID(), ex);
    } catch (Exception ex) {
      failure = ex;
      throw new IOException("Failed to fetch DR block for container " +
          request.getContainerID(), ex);
    } finally {
      context.cancel(failure);
    }
  }

  public CompletableFuture<DRContainerChecksumResponseProto> getDRContainerChecksum(
      DRContainerChecksumRequestProto request, long timeout, TimeUnit unit) {
    CompletableFuture<DRContainerChecksumResponseProto> response =
        new CompletableFuture<>();
    IntraDatanodeProtocolServiceStub requestClient = timeout > 0 ?
        client.withDeadlineAfter(timeout, unit) : client;
    requestClient.getDRContainerChecksum(request,
        new StreamObserver<DRContainerChecksumResponseProto>() {
          @Override
          public void onNext(DRContainerChecksumResponseProto value) {
            response.complete(value);
          }

          @Override
          public void onError(Throwable throwable) {
            response.completeExceptionally(throwable);
          }

          @Override
          public void onCompleted() {
            if (!response.isDone()) {
              response.completeExceptionally(new IOException(
                  "DR checksum response completed without a value for " +
                      "container " + request.getContainerID()));
            }
          }
        });
    return response;
  }

  private IntraDatanodeProtocolServiceBlockingStub withBlockingDeadline(
      long timeout, TimeUnit unit) {
    return timeout > 0 ?
        blockingClient.withDeadlineAfter(timeout, unit) : blockingClient;
  }

  private void shutdown() {
    if (!closed.getAndSet(true)) {
      LOG.debug("{}: shutdown", this);
      channel.shutdown();
      try {
        channel.awaitTermination(5, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        LOG.error("failed to shutdown replication channel", e);
        Thread.currentThread().interrupt();
      }
    }
  }

  public void forceClose() {
    closed.set(true);
    LOG.debug("{}: force shutdown", this);
    channel.shutdownNow();
  }

  public boolean awaitTermination(long timeout, TimeUnit unit)
      throws InterruptedException {
    return channel.awaitTermination(timeout, unit);
  }

  @Override
  public void close() {
    shutdown();
  }

  @Override
  public String toString() {
    return debugString;
  }
}
