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

import static org.apache.hadoop.hdds.protocol.datanode.proto.IntraDatanodeProtocolServiceGrpc.getUploadMethod;

import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerChecksumRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerChecksumResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.SendContainerRequest;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.SendContainerResponse;
import org.apache.hadoop.hdds.protocol.datanode.proto.IntraDatanodeProtocolServiceGrpc;
import org.apache.hadoop.ozone.container.dr.ContainerDRReplicationConfig;
import org.apache.hadoop.ozone.container.dr.DRBlockDeltaRecord;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumInfo;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumMismatchException;
import org.apache.ratis.grpc.util.ZeroCopyMessageMarshaller;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedOutputStream;
import org.apache.ratis.thirdparty.com.google.protobuf.MessageLite;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Service to make containers available for replication.
 */
public class GrpcReplicationService extends IntraDatanodeProtocolServiceGrpc.IntraDatanodeProtocolServiceImplBase {

  private static final Logger LOG = LoggerFactory.getLogger(GrpcReplicationService.class);

  static final int BUFFER_SIZE = 1024 * 1024;
  static final int DEFAULT_DR_DELTA_MAX_RECORDS = 1000;
  static final long DEFAULT_DR_DELTA_MAX_BYTES = 0L;
  static final long DEFAULT_DR_DELTA_MAX_SERIALIZED_BYTES = 0L;
  private static final long DR_STREAM_READY_WAIT_MILLIS = 10L;

  private final ContainerImporter importer;

  @Nullable
  private final DRContainerReplicationSource drSource;
  private final Executor blockFetchExecutor;
  private final int maxDeltaRecords;
  private final long maxDeltaBytes;
  private final long maxDeltaSerializedBytes;

  private final ZeroCopyMessageMarshaller<SendContainerRequest>
      sendContainerZeroCopyMessageMarshaller;

  public GrpcReplicationService(ContainerImporter importer) {
    this(importer, Runnable::run, null, null);
  }

  GrpcReplicationService(ContainerImporter importer, Executor blockFetchExecutor,
      @Nullable DRContainerReplicationSource drSource, @Nullable ContainerDRReplicationConfig drConfig) {
    this.importer = importer;
    this.drSource = drSource;
    this.blockFetchExecutor = blockFetchExecutor;
    this.maxDeltaRecords = drConfig == null ? DEFAULT_DR_DELTA_MAX_RECORDS : drConfig.getMaxBatchRecords();
    this.maxDeltaBytes = drConfig == null ? DEFAULT_DR_DELTA_MAX_BYTES : drConfig.getMaxBatchBytes();
    this.maxDeltaSerializedBytes = drConfig == null
        ? DEFAULT_DR_DELTA_MAX_SERIALIZED_BYTES : drConfig.getMaxBatchSerializedBytes();

    sendContainerZeroCopyMessageMarshaller = new ZeroCopyMessageMarshaller<>(
            SendContainerRequest.getDefaultInstance());
  }

  public ServerServiceDefinition bindServiceWithZeroCopy() {
    ServerServiceDefinition orig = super.bindService();

    Set<String> methodNames = new HashSet<>();
    ServerServiceDefinition.Builder builder =
        ServerServiceDefinition.builder(orig.getServiceDescriptor().getName());

    // Add `upload` method with zerocopy marshaller.
    MethodDescriptor<SendContainerRequest, SendContainerResponse> uploadMethod =
        getUploadMethod();
    addZeroCopyMethod(orig, builder, uploadMethod,
        sendContainerZeroCopyMessageMarshaller);
    methodNames.add(uploadMethod.getFullMethodName());

    // Add other methods as is.
    orig.getMethods().stream().filter(
        x -> !methodNames.contains(x.getMethodDescriptor().getFullMethodName())
    ).forEach(
        builder::addMethod
    );

    return builder.build();
  }

  private static <Req extends MessageLite, Resp> void addZeroCopyMethod(
      ServerServiceDefinition orig,
      ServerServiceDefinition.Builder newServiceBuilder,
      MethodDescriptor<Req, Resp> origMethod,
      ZeroCopyMessageMarshaller<Req> zeroCopyMarshaller) {
    MethodDescriptor<Req, Resp> newMethod = origMethod.toBuilder()
        .setRequestMarshaller(zeroCopyMarshaller)
        .build();
    @SuppressWarnings("unchecked")
    ServerCallHandler<Req, Resp> serverCallHandler =
        (ServerCallHandler<Req, Resp>) orig.getMethod(
            newMethod.getFullMethodName()).getServerCallHandler();
    newServiceBuilder.addMethod(newMethod, serverCallHandler);
  }

  @Override
  public StreamObserver<SendContainerRequest> upload(
      StreamObserver<SendContainerResponse> responseObserver) {
    return new SendContainerRequestHandler(importer, responseObserver,
        sendContainerZeroCopyMessageMarshaller);
  }

  @Override
  public void getDRContainerDeltaBatch(DRContainerDeltaRequestProto request,
      StreamObserver<DRContainerDeltaResponseProto> responseObserver) {
    long containerID = request.getContainerID();
    int maxRecords = boundedLimit(request.hasMaxRecords() ?
        request.getMaxRecords() : 0, maxDeltaRecords);
    long maxBytes = boundedLimit(request.hasMaxBytes() ?
        request.getMaxBytes() : 0L, maxDeltaBytes);
    long maxSerializedBytes = boundedLimit(request.hasMaxSerializedBytes() ?
        request.getMaxSerializedBytes() : 0L, maxDeltaSerializedBytes);
    LOG.debug("Fetching DR delta records for container {} from BCSID {}",
        containerID, request.getFromBlockCommitSequenceId());
    try {
      DRDeltaSourceResult result = requireDRSource().listDRBlockDeltaBatch(containerID,
          request.getFromBlockCommitSequenceId(), maxRecords, maxBytes);
      DRContainerDeltaResponseProto.Builder response =
          DRContainerDeltaResponseProto.newBuilder()
              .setContainerID(containerID)
              .setStatus(result.getStatus())
              .setSourceContainerState(result.getSourceContainerState())
              .setSourceBlockCommitSequenceId(
                  result.getSourceBlockCommitSequenceId());
      if (!result.getStatusReason().isEmpty()) {
        response.setStatusReason(result.getStatusReason());
      }
      if (result.getSourceFinalBlockCommitSequenceId() > 0) {
        response.setSourceFinalBlockCommitSequenceId(
            result.getSourceFinalBlockCommitSequenceId());
      }
      if (result.getOldestAvailableDeltaBlockCommitSequenceId() > 0) {
        response.setOldestAvailableDeltaBlockCommitSequenceId(
            result.getOldestAvailableDeltaBlockCommitSequenceId());
      }
      LOG.debug("Found {} DR delta records for container {} from BCSID {}; " +
              "source BCSID is {}, status is {}", result.getRecords().size(),
          containerID, request.getFromBlockCommitSequenceId(),
          result.getSourceBlockCommitSequenceId(), result.getStatus());
      long latestAddedBlockCommitSequenceId = addDeltaRecords(containerID,
          result.getRecords(), response, maxSerializedBytes);
      if (response.getStatus() == DRContainerDeltaResponseProto.Status
          .DR_DELTA_OK && latestAddedBlockCommitSequenceId > 0) {
        response.setSourceBlockCommitSequenceId(
            latestAddedBlockCommitSequenceId);
      }
      responseObserver.onNext(response.build());
      responseObserver.onCompleted();
    } catch (IOException | RuntimeException e) {
      LOG.warn("Error fetching DR delta records for container {}",
          containerID, e);
      responseObserver.onError(e);
    }
  }

  private long addDeltaRecords(long containerID, List<DRBlockDeltaRecord> records,
      DRContainerDeltaResponseProto.Builder response, long maxSerializedBytes)
      throws IOException {
    long serializedSize = response.build().getSerializedSize();
    long latestAddedBlockCommitSequenceId = 0L;
    for (DRBlockDeltaRecord record : records) {
      ContainerProtos.DRBlockDeltaRecord proto = record.getProtoBufMessage();
      int protoSize = proto.getSerializedSize();
      int recordSerializedSize = CodedOutputStream.computeTagSize(
          DRContainerDeltaResponseProto.DELTA_FIELD_NUMBER) +
          CodedOutputStream.computeUInt32SizeNoTag(protoSize) + protoSize;
      if (serializedSize + recordSerializedSize >
          ContainerDRReplicationConfig.MAX_GRPC_RESPONSE_BYTES) {
        throw new IOException("DR delta record for container " + containerID +
            " exceeds the gRPC response limit");
      }
      if (exceedsSerializedLimit(response.getDeltaCount(), serializedSize,
          recordSerializedSize, maxSerializedBytes)) {
        break;
      }
      response.addDelta(proto);
      latestAddedBlockCommitSequenceId = Math.max(
          latestAddedBlockCommitSequenceId,
          record.getBlockCommitSequenceId());
      serializedSize += recordSerializedSize;
    }
    return latestAddedBlockCommitSequenceId;
  }

  private static boolean exceedsSerializedLimit(int deltaCount,
      long serializedSize, int recordSerializedSize, long maxSerializedBytes) {
    if (maxSerializedBytes <= 0 || deltaCount == 0) {
      return false;
    }
    return serializedSize + recordSerializedSize > maxSerializedBytes;
  }

  private static int boundedLimit(int requested, int configured) {
    if (configured <= 0) {
      return requested > 0 ? requested : DEFAULT_DR_DELTA_MAX_RECORDS;
    }
    return requested > 0 ? Math.min(requested, configured) : configured;
  }

  private static long boundedLimit(long requested, long configured) {
    if (configured <= 0) {
      return requested;
    }
    return requested > 0 ? Math.min(requested, configured) : configured;
  }

  @Override
  public void fetchDRBlock(DRFetchBlockRequestProto request,
      StreamObserver<DRFetchBlockResponseProto> responseObserver) {
    try {
      blockFetchExecutor.execute(
          () -> fetchDRBlockInternal(request, responseObserver));
    } catch (RejectedExecutionException ex) {
      responseObserver.onError(ex);
    }
  }

  private void fetchDRBlockInternal(DRFetchBlockRequestProto request,
      StreamObserver<DRFetchBlockResponseProto> responseObserver) {
    long containerID = request.getContainerID();
    ServerCallStreamObserver<DRFetchBlockResponseProto> serverObserver =
        responseObserver instanceof ServerCallStreamObserver ?
            (ServerCallStreamObserver<DRFetchBlockResponseProto>)
                responseObserver : null;
    LOG.debug("Fetching DR block localID {} for container {} at BCSID {}",
        request.getBlockData().getBlockID().getLocalID(), containerID,
        request.getBlockData().getBlockID().getBlockCommitSequenceId());
    try {
      requireDRSource().fetchDRBlock(request, new DRBlockResponseWriter() {
        @Override
        public void write(DRFetchBlockResponseProto response)
            throws IOException {
          waitUntilReady(serverObserver, containerID);
          try {
            responseObserver.onNext(response);
          } catch (RuntimeException ex) {
            throw new IOException("Failed to stream DR block response for " +
                "container " + containerID, ex);
          }
        }

        @Override
        public boolean isCancelled() {
          return serverObserver != null && serverObserver.isCancelled();
        }
      });
      responseObserver.onCompleted();
    } catch (IOException | RuntimeException e) {
      if (serverObserver != null && serverObserver.isCancelled()) {
        LOG.debug("DR block fetch was cancelled for container {}", containerID);
        return;
      }
      LOG.warn("Error fetching DR block localID {} for container {}",
          request.getBlockData().getBlockID().getLocalID(), containerID, e);
      if (e instanceof DRBlockUnavailableException) {
        // NOT_FOUND is reserved for a missing DR block or source container.
        responseObserver.onError(Status.NOT_FOUND.withDescription(e.getMessage()).asRuntimeException());
      } else {
        responseObserver.onError(e);
      }
    }
  }

  @Override
  public void getDRContainerChecksum(DRContainerChecksumRequestProto request,
      StreamObserver<DRContainerChecksumResponseProto> responseObserver) {
    long containerID = request.getContainerID();
    try {
      DRContainerChecksumInfo checksum =
          requireDRSource().getDRContainerChecksum(
              containerID, request.getValidationBlockCommitSequenceId(),
              request.getExpectedFinalBlockCommitSequenceId(),
              request.getCurrentChecksumVersion());
      responseObserver.onNext(DRContainerChecksumResponseProto.newBuilder()
          .setContainerID(checksum.getContainerID())
          .setFinalBlockCommitSequenceId(
              checksum.getFinalBlockCommitSequenceId())
          .setValidationBlockCommitSequenceId(
              checksum.getValidationBlockCommitSequenceId())
          .setChecksumVersion(checksum.getVersion())
          .setContainerDataChecksum(
              ByteString.copyFrom(checksum.getContainerDataChecksum()))
          .build());
      responseObserver.onCompleted();
    } catch (DRContainerChecksumMismatchException e) {
      LOG.warn("DR checksum rejected for container {}", containerID, e);
      responseObserver.onError(Status.FAILED_PRECONDITION
          .withDescription(e.getMessage()).withCause(e).asRuntimeException());
    } catch (IOException | RuntimeException e) {
      LOG.warn("Error calculating DR checksum for container {}", containerID,
          e);
      responseObserver.onError(e);
    }
  }

  private DRContainerReplicationSource requireDRSource() throws IOException {
    if (drSource == null) {
      throw new IOException("DR container replication source is unavailable");
    }
    return drSource;
  }

  private static void waitUntilReady(
      ServerCallStreamObserver<DRFetchBlockResponseProto> observer,
      long containerID) throws IOException {
    if (observer == null) {
      return;
    }
    while (!observer.isReady()) {
      if (observer.isCancelled()) {
        throw new IOException("DR block fetch was cancelled for container " +
            containerID);
      }
      try {
        Thread.sleep(DR_STREAM_READY_WAIT_MILLIS);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while waiting to stream DR block " +
            "for container " + containerID, ex);
      }
    }
  }
}
