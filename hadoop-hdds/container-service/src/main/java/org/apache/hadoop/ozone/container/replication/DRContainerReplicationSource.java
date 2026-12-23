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

import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.Result.CONTAINER_NOT_FOUND;
import static org.apache.hadoop.ozone.OzoneConsts.SCHEMA_V3;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.scm.container.common.helpers.StorageContainerException;
import org.apache.hadoop.ozone.common.Checksum;
import org.apache.hadoop.ozone.common.ChecksumData;
import org.apache.hadoop.ozone.common.ChunkBufferToByteString;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.helpers.ChunkInfo;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.dr.ContainerDRReplicationConfig;
import org.apache.hadoop.ozone.container.dr.DRBlockDeltaRecord;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumCalculator;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumInfo;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumMismatchException;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Context;

/**
 * Serves DR deltas and blocks from the source datanode.
 */
public class DRContainerReplicationSource {

  private final ContainerController controller;
  private final ChunkManager chunkManager;

  private final long maxBlockResponseBytes;
  private final long maxDeltaSerializedBytes;

  public DRContainerReplicationSource(ContainerController controller,
      ChunkManager chunkManager, ContainerDRReplicationConfig drConfig) {
    this.controller = controller;
    this.chunkManager = chunkManager;
    this.maxBlockResponseBytes = drConfig.getMaxBlockResponseBytes();
    this.maxDeltaSerializedBytes = drConfig.getMaxBatchSerializedBytes();
  }

  public List<DRBlockDeltaRecord> listDRBlockDeltas(long containerId,
      long fromBlockCommitSequenceId, int maxRecords, long maxBytes)
      throws IOException {
    return listDRBlockDeltaBatch(containerId, fromBlockCommitSequenceId,
        maxRecords, maxBytes).getRecords();
  }

  public DRDeltaSourceResult listDRBlockDeltaBatch(long containerId,
      long fromBlockCommitSequenceId, int maxRecords, long maxBytes)
      throws IOException {
    Container container = controller.getContainer(containerId);
    if (container == null) {
      return DRDeltaSourceResult.containerNotFound("CONTAINER_NOT_FOUND");
    }
    if (!(container instanceof KeyValueContainer)) {
      return DRDeltaSourceResult.deltaTableUnavailable(
          ContainerProtos.ContainerDataProto.State.UNHEALTHY, 0L,
          "UNSUPPORTED_CONTAINER_TYPE");
    }

    KeyValueContainerData containerData =
        ((KeyValueContainer) container).getContainerData();
    ContainerProtos.ContainerDataProto.State state = containerData.getState();
    long containerBcsId = containerData.getBlockCommitSequenceId();
    if (!containerData.hasSchema(SCHEMA_V3)) {
      return DRDeltaSourceResult.deltaTableUnavailable(state, containerBcsId,
          "SCHEMA_UNSUPPORTED");
    }
    DRBlockDeltaBatch deltaBatch = readDRBlockDeltas(containerData,
        containerId, fromBlockCommitSequenceId, maxRecords, maxBytes);
    List<DRBlockDeltaRecord> records = deltaBatch.getBatch();
    long sourceFinalBcsId =
        state == ContainerProtos.ContainerDataProto.State.CLOSED ?
            containerBcsId : 0L;
    // Delta cleanup leaves the latest EOF BCSID in metadata. Without this
    // check an empty target could mistake deleted deltas for a container that
    // never had an EOF block and skip the committed blocks.
    if (state == ContainerProtos.ContainerDataProto.State.CLOSED &&
        !deltaBatch.hasDeltas() &&
        deltaBatch.getLatestEofBlockCommitSequenceId() >
            fromBlockCommitSequenceId) {
      return DRDeltaSourceResult.deltaGap(state,
          deltaBatch.getLatestEofBlockCommitSequenceId(), sourceFinalBcsId, 0L,
          "DELTA_GAP");
    }
    long sourceBcsId;
    if (deltaBatch.hasBatch()) {
      // Report the latest full block delta included in this response. The
      // target must only advance to what it can apply from the returned batch.
      sourceBcsId = deltaBatch.getLatestBatchBlockCommitSequenceId();
    } else if (deltaBatch.hasDeltas()) {
      // The source has retained full block deltas, but none are newer than the
      // requested watermark. Report the latest retained delta without moving
      // progress backward.
      sourceBcsId = Math.max(fromBlockCommitSequenceId,
          deltaBatch.getLatestAvailableBlockCommitSequenceId());
    } else {
      // Open containers can advance their physical BCSID with incremental
      // PutBlocks before a full block delta exists, so do not report that
      // physical BCSID as replicated progress.
      sourceBcsId = Math.min(containerBcsId, fromBlockCommitSequenceId);
    }
    if (records.isEmpty()) {
      return DRDeltaSourceResult.noNewDeltas(state, sourceBcsId, sourceFinalBcsId);
    }
    return DRDeltaSourceResult.ok(state, sourceBcsId, sourceFinalBcsId, records,
        records.get(0).getBlockCommitSequenceId());
  }

  private DRBlockDeltaBatch readDRBlockDeltas(
      KeyValueContainerData containerData, long containerId,
      long fromBlockCommitSequenceId, int maxRecords, long maxBytes)
      throws IOException {
    List<DRBlockDeltaRecord> batch = new ArrayList<>();
    long latestAvailableBlockCommitSequenceId = 0L;
    long latestBatchBlockCommitSequenceId = 0L;
    long latestEofBlockCommitSequenceId = 0L;
    long bytes = 0L;
    long serializedBytes = 0L;
    try (DBHandle db = BlockUtils.getDB(containerData,
        containerData.getVolume().getConf());
         BlockIterator<DRBlockDeltaRecord> iterator =
             db.getStore().getBlockDeltaIterator(containerId)) {
      Long persistedLatestEofBlockCommitSequenceId =
          db.getStore().getMetadataTable().get(
              containerData.getDRLatestEofBcsIdKey());
      if (persistedLatestEofBlockCommitSequenceId != null) {
        latestEofBlockCommitSequenceId =
            persistedLatestEofBlockCommitSequenceId;
      }
      while (iterator.hasNext()) {
        if (Context.current().isCancelled()) {
          throw new IOException("DR delta fetch was cancelled for container " +
              containerId);
        }
        DRBlockDeltaRecord record = iterator.nextBlock();
        if (Context.current().isCancelled()) {
          throw new IOException("DR delta fetch was cancelled for container " +
              containerId);
        }
        latestAvailableBlockCommitSequenceId = Math.max(
            latestAvailableBlockCommitSequenceId,
            record.getBlockCommitSequenceId());
        if (record.getBlockCommitSequenceId() <= fromBlockCommitSequenceId) {
          continue;
        }
        if (!batch.isEmpty() && maxBytes > 0 &&
            bytes + record.getCommittedLength() > maxBytes) {
          break;
        }
        int recordSerializedSize =
            record.getProtoBufMessage().getSerializedSize();
        if (!batch.isEmpty() && maxDeltaSerializedBytes > 0 &&
            serializedBytes + recordSerializedSize >
                maxDeltaSerializedBytes) {
          break;
        }
        batch.add(record);
        latestBatchBlockCommitSequenceId = Math.max(
            latestBatchBlockCommitSequenceId,
            record.getBlockCommitSequenceId());
        bytes += record.getCommittedLength();
        serializedBytes += recordSerializedSize;
        if (batch.size() >= maxRecords) {
          break;
        }
      }
    }
    return new DRBlockDeltaBatch(batch, latestAvailableBlockCommitSequenceId,
        latestBatchBlockCommitSequenceId,
        latestEofBlockCommitSequenceId);
  }

  private static final class DRBlockDeltaBatch {
    private final List<DRBlockDeltaRecord> batch;
    private final long latestAvailableBlockCommitSequenceId;
    private final long latestBatchBlockCommitSequenceId;
    private final long latestEofBlockCommitSequenceId;

    private DRBlockDeltaBatch(List<DRBlockDeltaRecord> batch,
        long latestAvailableBlockCommitSequenceId,
        long latestBatchBlockCommitSequenceId,
        long latestEofBlockCommitSequenceId) {
      this.batch = batch;
      this.latestAvailableBlockCommitSequenceId =
          latestAvailableBlockCommitSequenceId;
      this.latestBatchBlockCommitSequenceId =
          latestBatchBlockCommitSequenceId;
      this.latestEofBlockCommitSequenceId =
          latestEofBlockCommitSequenceId;
    }

    private List<DRBlockDeltaRecord> getBatch() {
      return batch;
    }

    private long getLatestAvailableBlockCommitSequenceId() {
      return latestAvailableBlockCommitSequenceId;
    }

    private long getLatestBatchBlockCommitSequenceId() {
      return latestBatchBlockCommitSequenceId;
    }

    private long getLatestEofBlockCommitSequenceId() {
      return latestEofBlockCommitSequenceId;
    }

    private boolean hasBatch() {
      return !batch.isEmpty();
    }

    private boolean hasDeltas() {
      return latestAvailableBlockCommitSequenceId > 0L;
    }
  }

  public void fetchDRBlock(ContainerProtos.DRFetchBlockRequestProto request,
      DRBlockResponseWriter writer) throws IOException {
    KeyValueContainer container;
    try {
      container = getKeyValueContainer(request.getContainerID());
    } catch (StorageContainerException ex) {
      if (ex.getResult() == CONTAINER_NOT_FOUND) {
        throw new DRBlockUnavailableException(ex.getMessage(), ex);
      }
      throw ex;
    }
    KeyValueContainerData containerData = container.getContainerData();
    ContainerProtos.BlockData requestedBlock = request.getBlockData();
    validateRequestedBlockData(containerData, request);
    BlockID blockID = BlockID.getFromProtobuf(requestedBlock.getBlockID());

    long maxResponseBytes = effectiveMaxResponseBytes(request);
    ContainerProtos.DRFetchBlockResponseProto.Builder response =
        newBlockResponse(requestedBlock, request);
    for (ContainerProtos.ChunkInfo chunkProto : requestedBlock.getChunksList()) {
      if (writer.isCancelled()) {
        throw new IOException("DR block fetch was cancelled for container " +
            request.getContainerID());
      }
      ChunkInfo chunkInfo = ChunkInfo.getFromProtoBuf(chunkProto);
      final ByteString data;
      final ChunkBufferToByteString buffer = chunkManager.readChunk(container, blockID, chunkInfo, null);
      try {
        data = buffer.toByteString(b -> ByteString.copyFrom(b.duplicate()));
      } finally {
        buffer.release();
      }
      if (writer.isCancelled()) {
        throw new IOException("DR block fetch was cancelled for container " +
            request.getContainerID());
      }
      ChecksumData checksumData = chunkInfo.getChecksumData();
      if (checksumData != null) {
        Checksum.verifyChecksum(data.asReadOnlyByteBuffer(), checksumData, 0);
      }
      ContainerProtos.DRChunkPayloadProto payload =
          ContainerProtos.DRChunkPayloadProto.newBuilder()
              .setBlockID(requestedBlock.getBlockID())
              .setChunkData(chunkProto)
              .setData(data)
              .build();
      ContainerProtos.DRFetchBlockResponseProto candidate =
          response.clone().addChunk(payload).build();
      if (response.getChunkCount() > 0 && maxResponseBytes > 0 &&
          candidate.getSerializedSize() > maxResponseBytes) {
        // Server streaming keeps each response bounded while allowing the
        // complete block to be transferred in one request.
        writer.write(response.build());
        response = newBlockResponse(requestedBlock, request);
        candidate = response.clone().addChunk(payload).build();
      }
      if (candidate.getSerializedSize() >
          ContainerDRReplicationConfig.MAX_GRPC_RESPONSE_BYTES) {
        throw new IOException("DR block response for container " +
            request.getContainerID() + " exceeds the gRPC response limit");
      }
      response.addChunk(payload);
    }
    if (writer.isCancelled()) {
      throw new IOException("DR block fetch was cancelled for container " +
          request.getContainerID());
    }
    response.setEndOfBlock(true);
    writer.write(response.build());
  }

  public DRContainerChecksumInfo getDRContainerChecksum(long containerId,
      long validationBlockCommitSequenceId,
      long expectedFinalBlockCommitSequenceId,
      int targetCurrentChecksumVersion) throws IOException {
    KeyValueContainer container = getKeyValueContainer(containerId);
    KeyValueContainerData data = container.getContainerData();
    if (data.getState() != ContainerProtos.ContainerDataProto.State.CLOSED) {
      throw new DRContainerChecksumMismatchException(
          "DR container checksum requires CLOSED source " +
          "container " + containerId + ", but state is " + data.getState());
    }
    if (data.getBlockCommitSequenceId() !=
        expectedFinalBlockCommitSequenceId) {
      throw new DRContainerChecksumMismatchException(
          "DR container checksum source BCSID " +
          data.getBlockCommitSequenceId() + " does not match expected final " +
          "BCSID " + expectedFinalBlockCommitSequenceId + " for container " +
          containerId);
    }
    int checksumVersion = DRContainerChecksumCalculator.selectChecksumVersion(
        targetCurrentChecksumVersion);
    try {
      return new DRContainerChecksumCalculator(data.getVolume().getConf())
          .calculateSource(container, validationBlockCommitSequenceId,
              expectedFinalBlockCommitSequenceId, checksumVersion);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while calculating DR checksum for " +
          "container " + containerId, e);
    }
  }

  private static ContainerProtos.DRFetchBlockResponseProto.Builder newBlockResponse(
      ContainerProtos.BlockData blockData,
      ContainerProtos.DRFetchBlockRequestProto request) {
    return ContainerProtos.DRFetchBlockResponseProto.newBuilder()
        .setContainerID(request.getContainerID())
        .setAssignmentEpoch(request.getAssignmentEpoch())
        .setBlockID(blockData.getBlockID());
  }

  private long effectiveMaxResponseBytes(
      ContainerProtos.DRFetchBlockRequestProto request) {
    if (maxBlockResponseBytes <= 0) {
      return 0L;
    }
    if (request.hasMaxResponseBytes() && request.getMaxResponseBytes() > 0) {
      return Math.min(maxBlockResponseBytes, request.getMaxResponseBytes());
    }
    return maxBlockResponseBytes;
  }

  private static void validateRequestedBlockData(
      KeyValueContainerData containerData,
      ContainerProtos.DRFetchBlockRequestProto request)
      throws IOException {
    ContainerProtos.BlockData requested = request.getBlockData();
    if (request.getContainerID() != requested.getBlockID().getContainerID()) {
      throw new IOException("DR block fetch request container " +
          request.getContainerID() + " does not match block container " +
          requested.getBlockID().getContainerID());
    }
    if (requested.getBlockID().getBlockCommitSequenceId() <= 0) {
      throw new IOException("DR block fetch request has invalid BCSID " +
          requested.getBlockID().getBlockCommitSequenceId());
    }
    BlockData decoded = BlockData.getFromProtoBuf(requested);
    long localID = requested.getBlockID().getLocalID();
    try (DBHandle db = BlockUtils.getDB(containerData,
        containerData.getVolume().getConf())) {
      BlockData existing = db.getStore().getBlockDataTable()
          .get(containerData.getBlockKey(localID));
      if (existing == null) {
        throw new DRBlockUnavailableException("Source block table does not contain localID " +
            localID + " for container " + request.getContainerID(), null);
      }
      if (existing.getBlockCommitSequenceId() !=
          decoded.getBlockCommitSequenceId() ||
          !existing.getProtoBufMessage().equals(requested)) {
        throw new IOException("Source block table does not match requested " +
            "DR full block snapshot for container " +
            request.getContainerID() + " localID " + localID);
      }
    }
  }

  private KeyValueContainerData getKeyValueContainerData(long containerId)
      throws IOException {
    return getKeyValueContainer(containerId).getContainerData();
  }

  private KeyValueContainer getKeyValueContainer(long containerId)
      throws IOException {
    Container container = controller.getContainer(containerId);

    if (container == null) {
      throw new StorageContainerException("Container " + containerId +
          " is not found.", CONTAINER_NOT_FOUND);
    }
    if (!(container instanceof KeyValueContainer)) {
      throw new IOException("DR delta operations are supported only for" +
          " keyvalue containers. Container: " + containerId);
    }

    return (KeyValueContainer) container;
  }
}
