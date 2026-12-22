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

import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto.Status.DR_DELTA_GAP;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto.Status.DR_DELTA_NO_NEW_DELTAS;
import static org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto.Status.DR_DELTA_TABLE_UNAVAILABLE;
import static org.apache.hadoop.ozone.OzoneConsts.GB;
import static org.apache.hadoop.ozone.OzoneConsts.SCHEMA_V2;
import static org.apache.hadoop.ozone.container.common.ContainerTestUtils.COMBINED_STAGE;
import static org.apache.hadoop.ozone.container.common.impl.ContainerImplTestUtils.newContainerSet;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerChecksumRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerChecksumResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRFetchBlockResponseProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.common.ChunkBuffer;
import org.apache.hadoop.ozone.container.ContainerTestHelper;
import org.apache.hadoop.ozone.container.common.ContainerTestUtils;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.helpers.ChunkInfo;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.utils.StorageVolumeUtil;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.RoundRobinVolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.dr.ContainerDRReplicationConfig;
import org.apache.hadoop.ozone.container.dr.DRBlockDeltaRecord;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumInfo;
import org.apache.hadoop.ozone.container.dr.DRContainerChecksumMismatchException;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueHandler;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.keyvalue.interfaces.ChunkManager;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.StatusRuntimeException;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

/**
 * Tests the DR RPCs of {@link GrpcReplicationService} and {@link DRContainerReplicationSource}.
 */
class TestGrpcReplicationServiceDR {

  @TempDir
  private Path tempDir;

  private ReplicationServer replicationServer;
  private OzoneConfiguration conf;
  private ContainerController containerController;
  private DRContainerReplicationSource drReplicationSource;
  private KeyValueHandler containerHandler;
  private ChunkManager chunkManager;
  private DatanodeDetails datanode;
  private static final long CONTAINER_ID = 123456L;

  @BeforeEach
  public void setUp() throws Exception {
    conf = new OzoneConfiguration();

    ReplicationServer.ReplicationConfig replicationConfig =
        conf.getObject(ReplicationServer.ReplicationConfig.class);

    SecurityConfig secConf = new SecurityConfig(conf);

    ContainerSet containerSet = newContainerSet();

    DatanodeDetails.Builder dn =
        DatanodeDetails.newBuilder().setUuid(UUID.randomUUID())
            .setHostName("localhost").setIpAddress("127.0.0.1")
            .setPersistedOpState(HddsProtos.NodeOperationalState.IN_SERVICE)
            .setPersistedOpStateExpiry(0);
    dn.addPort(DatanodeDetails.newPort(DatanodeDetails.Port.Name.REPLICATION, replicationConfig.getPort()));
    datanode = dn.build();

    final String testDir =
        Files.createDirectory(tempDir.resolve("VolumeDir")).toString();

    MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    when(volumeSet.getVolumesList()).thenReturn(Collections.singletonList(
        new HddsVolume.Builder(testDir).conf(conf).build()));

    containerHandler = ContainerTestUtils.getKeyValueHandler(conf, datanode.getUuidString(), containerSet, volumeSet);

    containerController = new ContainerController(containerSet,
        Collections.singletonMap(
            ContainerProtos.ContainerType.KeyValueContainer, containerHandler));
    chunkManager = containerHandler.getChunkManager();
    drReplicationSource = new DRContainerReplicationSource(
        containerController, chunkManager,
        conf.getObject(ContainerDRReplicationConfig.class));

    KeyValueContainerData data = new KeyValueContainerData(
        CONTAINER_ID,
        ContainerLayoutVersion.FILE_PER_BLOCK, GB, UUID.randomUUID().toString(),
        datanode.getUuidString());
    KeyValueContainer container = new KeyValueContainer(data, conf);
    StorageVolumeUtil.getHddsVolumesList(volumeSet.getVolumesList())
        .forEach(hddsVolume -> hddsVolume.setDbParentDir(tempDir.toFile()));
    container.create(volumeSet, new RoundRobinVolumeChoosingPolicy(),
        "test-replication");
    containerSet.addContainer(container);
    container.close();

    replicationServer =
        new ReplicationServer(replicationConfig, secConf,
            null, mock(ContainerImporter.class), datanode.threadNamePrefix(),
            conf.getObject(ContainerDRReplicationConfig.class),
            drReplicationSource);
    replicationServer.start();
  }

  @AfterEach
  public void cleanup() {
    replicationServer.stop();
    containerHandler.stop();
  }

  @Test
  void listDRBlockDeltasReturnsSameLocalIDPutBlocksInOnePull()
      throws IOException {
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData, conf);
         BatchOperation batch = db.getStore().getBatchHandler()
             .initBatchOperation()) {
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 10L, 7L, 42L, 1000L));
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 11L, 9L, 21L, 1500L));
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 12L, 9L, 43L, 2000L));
      db.getStore().getBatchHandler().commitBatchOperation(batch);
      assertNotNull(db.getStore().getDRBlockDeltaTable().get(
          containerData.getDRBlockDeltaKey(12L, 9L)));
    }
    List<DRBlockDeltaRecord> deltas =
        drReplicationSource.listDRBlockDeltas(
            CONTAINER_ID, 10L, 1000, 0L);

    assertEquals(2, deltas.size());
    assertEquals(11L, deltas.get(0).getBlockCommitSequenceId());
    assertEquals(9L, deltas.get(0).getLocalID());
    assertEquals(12L, deltas.get(1).getBlockCommitSequenceId());
    assertEquals(9L, deltas.get(1).getLocalID());
  }

  @Test
  void listDRBlockDeltasOnlyReadsRequestedContainerPrefix()
      throws IOException {
    long otherContainerId = CONTAINER_ID + 1;
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData, conf);
         BatchOperation batch = db.getStore().getBatchHandler()
             .initBatchOperation()) {
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 2L, 7L, 42L, 1000L));
      KeyValueContainerData otherContainerData = new KeyValueContainerData(
          otherContainerId, ContainerLayoutVersion.FILE_PER_BLOCK, GB,
          UUID.randomUUID().toString(), UUID.randomUUID().toString());
      otherContainerData.setSchemaVersion(containerData.getSchemaVersion());
      db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
          otherContainerData.getDRBlockDeltaKey(3L, 9L),
          deltaRecord(otherContainerId, 3L, 9L, 21L, 1500L));
      db.getStore().getBatchHandler().commitBatchOperation(batch);
    }
    List<DRBlockDeltaRecord> deltas =
        drReplicationSource.listDRBlockDeltas(
            CONTAINER_ID, 0L, 1000, 0L);

    assertEquals(1, deltas.size());
    assertEquals(CONTAINER_ID, deltas.get(0).getContainerID());
    assertEquals(2L, deltas.get(0).getBlockCommitSequenceId());
  }

  @Test
  void blockDeltaIteratorOnlyReadsRequestedContainerPrefix()
      throws IOException {
    long otherContainerId = CONTAINER_ID + 1;
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData, conf);
         BatchOperation batch = db.getStore().getBatchHandler()
             .initBatchOperation()) {
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 2L, 7L, 42L, 1000L));
      KeyValueContainerData otherContainerData = new KeyValueContainerData(
          otherContainerId, ContainerLayoutVersion.FILE_PER_BLOCK, GB,
          UUID.randomUUID().toString(), UUID.randomUUID().toString());
      otherContainerData.setSchemaVersion(containerData.getSchemaVersion());
      db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
          otherContainerData.getDRBlockDeltaKey(3L, 9L),
          deltaRecord(otherContainerId, 3L, 9L, 21L, 1500L));
      db.getStore().getBatchHandler().commitBatchOperation(batch);

      try (BlockIterator<DRBlockDeltaRecord> iterator =
               db.getStore().getBlockDeltaIterator(CONTAINER_ID)) {
        assertTrue(iterator.hasNext());
        DRBlockDeltaRecord delta = iterator.nextBlock();
        assertEquals(CONTAINER_ID, delta.getContainerID());
        assertEquals(2L, delta.getBlockCommitSequenceId());
        assertFalse(iterator.hasNext());
      }
    }
  }

  @Test
  void sourceReportsNoNewDeltasOnlyWhenSourceBcsidIsNotAhead()
      throws IOException {
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 0L, 1000, 0L);

    assertEquals(DR_DELTA_NO_NEW_DELTAS, result.getStatus());
    assertEquals(0L, result.getSourceBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED,
        result.getSourceContainerState());
  }

  @Test
  void quasiClosedSourceDoesNotReportFinalBcsidWhenNoNewDeltas()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    KeyValueContainerData containerData = container.getContainerData();
    container.updateBlockCommitSequenceId(12L);
    containerData.setState(ContainerProtos.ContainerDataProto.State.QUASI_CLOSED);
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 12L, 1000, 0L);

    assertEquals(DR_DELTA_NO_NEW_DELTAS, result.getStatus());
    assertEquals(12L, result.getSourceBlockCommitSequenceId());
    assertEquals(0L, result.getSourceFinalBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.QUASI_CLOSED,
        result.getSourceContainerState());
  }

  @Test
  void openSourceReportsNoNewDeltasForIncrementalChunkProgress()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    KeyValueContainerData containerData = container.getContainerData();
    container.updateBlockCommitSequenceId(12L);
    containerData.setState(ContainerProtos.ContainerDataProto.State.OPEN);
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 10L, 1000, 0L);

    assertEquals(DR_DELTA_NO_NEW_DELTAS, result.getStatus());
    assertEquals(10L, result.getSourceBlockCommitSequenceId());
    assertEquals(0L, result.getSourceFinalBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.OPEN,
        result.getSourceContainerState());
  }

  @Test
  void openSourceReportsPhysicalBcsidWhenBehindRequestedWatermark()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    KeyValueContainerData containerData =
        (KeyValueContainerData) container.getContainerData();
    container.updateBlockCommitSequenceId(8L);
    containerData.setState(ContainerProtos.ContainerDataProto.State.OPEN);
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 10L, 1000, 0L);

    assertEquals(DR_DELTA_NO_NEW_DELTAS, result.getStatus());
    assertEquals(8L, result.getSourceBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.OPEN,
        result.getSourceContainerState());
  }

  @Test
  void closedSourceReportsNoNewDeltasWhenOnlyNonEofPutBlocksExist()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    container.updateBlockCommitSequenceId(12L);
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 10L, 1000, 0L);

    assertEquals(DR_DELTA_NO_NEW_DELTAS, result.getStatus());
    assertEquals(10L, result.getSourceBlockCommitSequenceId());
    assertEquals(12L, result.getSourceFinalBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED,
        result.getSourceContainerState());
  }

  @Test
  void closedSourceReportsGapWhenEofDeltasWereDeleted()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    KeyValueContainerData containerData = container.getContainerData();
    container.updateBlockCommitSequenceId(12L);
    try (DBHandle db = BlockUtils.getDB(containerData, conf)) {
      db.getStore().getMetadataTable().put(
          containerData.getDRLatestEofBcsIdKey(), 10L);
    }

    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 0L, 1000, 0L);

    assertEquals(DR_DELTA_GAP, result.getStatus());
    assertEquals("DELTA_GAP", result.getStatusReason());
    assertEquals(10L, result.getSourceBlockCommitSequenceId());
    assertEquals(12L, result.getSourceFinalBlockCommitSequenceId());
  }

  @Test
  void sourceReportsLatestDeltaBcsidWhenCloseBcsidIsAhead()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    KeyValueContainerData containerData = container.getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData, conf);
         BatchOperation batch = db.getStore().getBatchHandler()
             .initBatchOperation()) {
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 2L, 7L, 42L, 1000L));
      db.getStore().getBatchHandler().commitBatchOperation(batch);
    }
    container.updateBlockCommitSequenceId(6L);
    containerData.setState(ContainerProtos.ContainerDataProto.State.CLOSED);
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 2L, 1000, 0L);

    assertEquals(DR_DELTA_NO_NEW_DELTAS, result.getStatus());
    assertEquals(2L, result.getSourceBlockCommitSequenceId());
    assertEquals(6L, result.getSourceFinalBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED,
        result.getSourceContainerState());
  }

  @Test
  void sourceReportsLatestReturnedBcsidWhenCommittedLengthBoundsBatch()
      throws IOException {
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData, conf);
         BatchOperation batch = db.getStore().getBatchHandler()
             .initBatchOperation()) {
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 2L, 7L, 42L, 1000L));
      putDRDelta(containerData, db, batch,
          deltaRecord(CONTAINER_ID, 3L, 8L, 43L, 1500L));
      db.getStore().getBatchHandler().commitBatchOperation(batch);
    }
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 0L, 1000, 42L);

    assertEquals(DRContainerDeltaResponseProto.Status.DR_DELTA_OK,
        result.getStatus());
    assertEquals(1, result.getRecords().size());
    assertEquals(2L, result.getRecords().get(0).getBlockCommitSequenceId());
    assertEquals(2L, result.getSourceBlockCommitSequenceId());
  }

  @Test
  void sourceReportsTableUnavailableForUnsupportedSchema()
      throws IOException {
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    containerData.setSchemaVersion(SCHEMA_V2);
    DRDeltaSourceResult result =
        drReplicationSource.listDRBlockDeltaBatch(
            CONTAINER_ID, 0L, 1000, 0L);

    assertEquals(DR_DELTA_TABLE_UNAVAILABLE, result.getStatus());
    assertEquals("SCHEMA_UNSUPPORTED", result.getStatusReason());
  }

  @Test
  void fetchDRBlockKeepsReadBufferReadableAfterChecksumVerification()
      throws IOException {
    KeyValueContainer container = (KeyValueContainer)
        containerController.getContainer(CONTAINER_ID);
    BlockID blockID = new BlockID(CONTAINER_ID, 1L);
    blockID.setBlockCommitSequenceId(1L);
    ChunkInfo chunkInfo = ContainerTestHelper.getChunk(
        blockID.getLocalID(), 0, 0, 6);
    ChunkBuffer data = ContainerTestHelper.getData(6);
    ByteString expected = data.toByteString();
    data.rewind();
    ContainerTestHelper.setDataChecksum(chunkInfo, data);
    chunkManager.writeChunk(container, blockID, chunkInfo, data,
        COMBINED_STAGE);
    BlockData blockData = new BlockData(blockID);
    blockData.addChunk(chunkInfo.getProtoBufMessage());
    try (DBHandle db = BlockUtils.getDB(container.getContainerData(), conf)) {
      db.getStore().getBlockDataTable().put(
          container.getContainerData().getBlockKey(blockID.getLocalID()),
          blockData);
    }
    List<DRFetchBlockResponseProto> responses = new java.util.ArrayList<>();

    drReplicationSource.fetchDRBlock(
        DRFetchBlockRequestProto.newBuilder()
            .setContainerID(CONTAINER_ID)
            .setAssignmentEpoch(1L)
            .setBlockData(blockData.getProtoBufMessage())
            .build(), responses::add);

    assertEquals(1, responses.size());
    assertEquals(1, responses.get(0).getChunkCount());
    assertEquals(expected, responses.get(0).getChunk(0).getData());
    assertTrue(responses.get(0).getEndOfBlock());
  }

  private static void putDRDelta(KeyValueContainerData containerData,
      DBHandle db, BatchOperation batch, DRBlockDeltaRecord delta)
      throws IOException {
    db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
        containerData.getDRBlockDeltaKey(
            delta.getBlockCommitSequenceId(), delta.getLocalID()), delta);
  }

  @Test
  void fetchDRBlockClassifiesMissingLiveBlockAsUnavailable() throws IOException {
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    DRBlockDeltaRecord delta = deltaRecord(CONTAINER_ID, 1L, 7L, 0L, 1000L);
    try (DBHandle db = BlockUtils.getDB(containerData, conf);
         BatchOperation batch = db.getStore().getBatchHandler().initBatchOperation()) {
      putDRDelta(containerData, db, batch, delta);
      db.getStore().getBatchHandler().commitBatchOperation(batch);
    }
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drReplicationSource, null);
    @SuppressWarnings("unchecked")
    StreamObserver<DRFetchBlockResponseProto> observer = mock(StreamObserver.class);

    subject.fetchDRBlock(DRFetchBlockRequestProto.newBuilder()
        .setContainerID(CONTAINER_ID)
        .setAssignmentEpoch(1L)
        .setBlockData(delta.getBlockData())
        .build(), observer);

    ArgumentCaptor<Throwable> error = ArgumentCaptor.forClass(Throwable.class);
    verify(observer).onError(error.capture());
    assertEquals(Status.Code.NOT_FOUND, Status.fromThrowable(error.getValue()).getCode());
    assertNull(Status.trailersFromThrowable(error.getValue()));
    verify(observer, never()).onNext(any());
    verify(observer, never()).onCompleted();
  }

  @Test
  void fetchDRBlockClassifiesMissingContainerAsUnavailable() {
    long missingContainerID = CONTAINER_ID + 1L;
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drReplicationSource, null);
    @SuppressWarnings("unchecked")
    StreamObserver<DRFetchBlockResponseProto> observer = mock(StreamObserver.class);

    subject.fetchDRBlock(DRFetchBlockRequestProto.newBuilder()
        .setContainerID(missingContainerID)
        .setAssignmentEpoch(1L)
        .setBlockData(deltaRecord(missingContainerID, 1L, 7L, 0L, 1000L).getBlockData())
        .build(), observer);

    ArgumentCaptor<Throwable> error = ArgumentCaptor.forClass(Throwable.class);
    verify(observer).onError(error.capture());
    assertEquals(Status.Code.NOT_FOUND, Status.fromThrowable(error.getValue()).getCode());
    assertNull(Status.trailersFromThrowable(error.getValue()));
    verify(observer, never()).onNext(any());
    verify(observer, never()).onCompleted();
  }

  @Test
  void fetchDRBlockDoesNotClassifySnapshotMismatchAsUnavailable() throws IOException {
    KeyValueContainerData containerData = (KeyValueContainerData)
        containerController.getContainer(CONTAINER_ID).getContainerData();
    try (DBHandle db = BlockUtils.getDB(containerData, conf)) {
      db.getStore().getBlockDataTable().put(containerData.getBlockKey(7L),
          BlockData.getFromProtoBuf(deltaRecord(CONTAINER_ID, 2L, 7L, 0L, 2000L).getBlockData()));
    }
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drReplicationSource, null);
    @SuppressWarnings("unchecked")
    StreamObserver<DRFetchBlockResponseProto> observer = mock(StreamObserver.class);

    subject.fetchDRBlock(DRFetchBlockRequestProto.newBuilder()
        .setContainerID(CONTAINER_ID)
        .setAssignmentEpoch(1L)
        .setBlockData(deltaRecord(CONTAINER_ID, 1L, 7L, 0L, 1000L).getBlockData())
        .build(), observer);

    ArgumentCaptor<Throwable> error = ArgumentCaptor.forClass(Throwable.class);
    verify(observer).onError(error.capture());
    assertEquals(Status.Code.UNKNOWN, Status.fromThrowable(error.getValue()).getCode());
    assertNull(Status.trailersFromThrowable(error.getValue()));
    assertTrue(error.getValue().getMessage().contains("does not match requested DR full block snapshot"));
    verify(observer, never()).onNext(any());
    verify(observer, never()).onCompleted();
  }

  @Test
  void fetchDRBlockWaitsForReadyObserver() throws Exception {
    DRContainerReplicationSource drSource = mock(DRContainerReplicationSource.class);
    DRFetchBlockRequestProto request = drBlockRequest();
    DRFetchBlockResponseProto response = DRFetchBlockResponseProto.newBuilder()
        .setContainerID(request.getContainerID())
        .setAssignmentEpoch(request.getAssignmentEpoch())
        .setBlockID(request.getBlockData().getBlockID())
        .setEndOfBlock(true)
        .build();
    doAnswer(invocation -> {
      invocation.getArgument(1, DRBlockResponseWriter.class).write(response);
      return null;
    }).when(drSource).fetchDRBlock(eq(request), any());
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    @SuppressWarnings("unchecked")
    ServerCallStreamObserver<DRFetchBlockResponseProto> observer =
        mock(ServerCallStreamObserver.class);
    when(observer.isReady()).thenReturn(false, true);

    subject.fetchDRBlock(request, observer);

    verify(observer).onNext(response);
    verify(observer).onCompleted();
  }

  @Test
  void fetchDRBlockStopsWhenObserverIsCancelled() throws Exception {
    DRContainerReplicationSource drSource = mock(DRContainerReplicationSource.class);
    DRFetchBlockRequestProto request = drBlockRequest();
    doAnswer(invocation -> {
      DRBlockResponseWriter writer =
          invocation.getArgument(1, DRBlockResponseWriter.class);
      assertTrue(writer.isCancelled());
      throw new IOException("cancelled");
    }).when(drSource).fetchDRBlock(eq(request), any());
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    @SuppressWarnings("unchecked")
    ServerCallStreamObserver<DRFetchBlockResponseProto> observer =
        mock(ServerCallStreamObserver.class);
    when(observer.isCancelled()).thenReturn(true);

    subject.fetchDRBlock(request, observer);

    verify(observer, never()).onError(any());
    verify(observer, never()).onCompleted();
  }

  @Test
  void getDRContainerDeltaBatchReportsCurrentSourceBCSIDWhenNoDeltas()
      throws IOException {
    DRContainerReplicationSource drSource = mock(DRContainerReplicationSource.class);
    when(drSource.listDRBlockDeltaBatch(1L, 10L, 1000, 0L))
        .thenReturn(DRDeltaSourceResult.noNewDeltas(
            ContainerProtos.ContainerDataProto.State.OPEN, 12L));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();

    subject.getDRContainerDeltaBatch(drRequest(1L, 10L), observer);

    DRContainerDeltaResponseProto response = observer.singleResponse();
    assertEquals(DR_DELTA_NO_NEW_DELTAS, response.getStatus());
    assertEquals(12L, response.getSourceBlockCommitSequenceId());
    assertEquals(0, response.getDeltaCount());
    assertTrue(observer.completed);
  }

  @Test
  void getDRContainerDeltaBatchReturnsClosedNoNewDeltasWithoutLongPoll()
      throws IOException {
    DRContainerReplicationSource drSource = mock(DRContainerReplicationSource.class);
    when(drSource.listDRBlockDeltaBatch(1L, 10L, 1000, 0L))
        .thenReturn(DRDeltaSourceResult.noNewDeltas(
            ContainerProtos.ContainerDataProto.State.CLOSED, 10L, 12L));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();

    subject.getDRContainerDeltaBatch(drRequest(1L, 10L), observer);

    DRContainerDeltaResponseProto response = observer.singleResponse();
    assertEquals(DR_DELTA_NO_NEW_DELTAS, response.getStatus());
    assertEquals(10L, response.getSourceBlockCommitSequenceId());
    assertEquals(12L, response.getSourceFinalBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED,
        response.getSourceContainerState());
    verify(drSource).listDRBlockDeltaBatch(1L, 10L, 1000, 0L);
    assertTrue(observer.completed);
  }

  @Test
  void getDRContainerDeltaBatchReturnsGapStatusWithoutBlockLookup()
      throws IOException {
    DRContainerReplicationSource drSource =
        mock(DRContainerReplicationSource.class);
    when(drSource.listDRBlockDeltaBatch(1L, 10L, 1000, 0L))
        .thenReturn(DRDeltaSourceResult.deltaGap(
            ContainerProtos.ContainerDataProto.State.CLOSED, 12L, 0L,
            "SOURCE_BCSID_AHEAD_WITHOUT_DELTA"));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();

    subject.getDRContainerDeltaBatch(drRequest(1L, 10L), observer);

    DRContainerDeltaResponseProto response = observer.singleResponse();
    assertEquals(DR_DELTA_GAP, response.getStatus());
    assertEquals("SOURCE_BCSID_AHEAD_WITHOUT_DELTA",
        response.getStatusReason());
    assertEquals(12L, response.getSourceBlockCommitSequenceId());
    assertEquals(12L, response.getSourceFinalBlockCommitSequenceId());
    assertEquals(ContainerProtos.ContainerDataProto.State.CLOSED,
        response.getSourceContainerState());
    assertEquals(0, response.getDeltaCount());
  }

  @Test
  void getDRContainerDeltaBatchIncludesCommittedBlockData() throws IOException {
    DRContainerReplicationSource drSource =
        mock(DRContainerReplicationSource.class);
    ContainerProtos.BlockData blockData = ContainerProtos.BlockData
        .newBuilder()
        .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
            .setContainerID(1L)
            .setLocalID(7L)
            .setBlockCommitSequenceId(11L))
        .setSize(42L)
        .build();
    DRBlockDeltaRecord delta = new DRBlockDeltaRecord(1L, 11L, 7L, 42L,
        1000L, blockData);
    when(drSource.listDRBlockDeltaBatch(1L, 10L, 1000, 0L))
        .thenReturn(DRDeltaSourceResult.ok(
            ContainerProtos.ContainerDataProto.State.OPEN, 12L,
            Collections.singletonList(delta), 11L));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();

    subject.getDRContainerDeltaBatch(drRequest(1L, 10L), observer);

    DRContainerDeltaResponseProto response = observer.singleResponse();
    assertEquals(ContainerProtos.DRContainerDeltaResponseProto.Status
        .DR_DELTA_OK, response.getStatus());
    assertEquals(11L, response.getSourceBlockCommitSequenceId());
    assertEquals(11L,
        response.getOldestAvailableDeltaBlockCommitSequenceId());
    assertEquals(1, response.getDeltaCount());
    assertTrue(response.getDelta(0).hasBlockData());
    assertEquals(blockData, response.getDelta(0).getBlockData());
  }

  @Test
  void getDRContainerChecksumReturnsVersionedSourceChecksum()
      throws IOException {
    DRContainerReplicationSource drSource =
        mock(DRContainerReplicationSource.class);
    DRContainerChecksumInfo checksum =
        new DRContainerChecksumInfo(1L, 10L, 12L, 1,
            new byte[] {1, 2, 3});
    when(drSource.getDRContainerChecksum(1L, 10L, 12L, 2))
        .thenReturn(checksum);
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRChecksumObserver observer = new CapturingDRChecksumObserver();

    subject.getDRContainerChecksum(
        DRContainerChecksumRequestProto.newBuilder()
            .setContainerID(1L)
            .setExpectedFinalBlockCommitSequenceId(12L)
            .setValidationBlockCommitSequenceId(10L)
            .setCurrentChecksumVersion(2)
            .build(),
        observer);

    DRContainerChecksumResponseProto response = observer.singleResponse();
    assertEquals(1L, response.getContainerID());
    assertEquals(10L, response.getValidationBlockCommitSequenceId());
    assertEquals(12L, response.getFinalBlockCommitSequenceId());
    assertEquals(1, response.getChecksumVersion());
    assertEquals(ByteString.copyFrom(new byte[] {1, 2, 3}),
        response.getContainerDataChecksum());
    assertTrue(observer.completed);
  }

  @Test
  void getDRContainerChecksumMapsSemanticRejectionToFailedPrecondition()
      throws IOException {
    DRContainerReplicationSource drSource =
        mock(DRContainerReplicationSource.class);
    when(drSource.getDRContainerChecksum(1L, 10L, 12L, 1))
        .thenThrow(new DRContainerChecksumMismatchException(
            "missing EOF delta history"));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRChecksumObserver observer = new CapturingDRChecksumObserver();

    subject.getDRContainerChecksum(
        DRContainerChecksumRequestProto.newBuilder()
            .setContainerID(1L)
            .setExpectedFinalBlockCommitSequenceId(12L)
            .setValidationBlockCommitSequenceId(10L)
            .setCurrentChecksumVersion(1)
            .build(),
        observer);

    assertTrue(observer.error instanceof StatusRuntimeException);
    assertEquals(Status.Code.FAILED_PRECONDITION,
        ((StatusRuntimeException) observer.error).getStatus().getCode());
    assertFalse(observer.completed);
  }

  @Test
  void getDRContainerDeltaBatchBoundsSerializedResponseSize()
      throws IOException {
    DRContainerReplicationSource drSource =
        mock(DRContainerReplicationSource.class);
    ContainerProtos.BlockData firstBlock = largeMetadataBlock(1L, 7L, 11L);
    ContainerProtos.BlockData secondBlock = largeMetadataBlock(1L, 8L, 12L);
    ContainerProtos.BlockData thirdBlock = largeMetadataBlock(1L, 9L, 13L);
    DRBlockDeltaRecord first = new DRBlockDeltaRecord(1L, 11L, 7L, 1L,
        1000L, firstBlock);
    DRBlockDeltaRecord second = new DRBlockDeltaRecord(1L, 12L, 8L, 1L,
        1001L, secondBlock);
    DRBlockDeltaRecord third = new DRBlockDeltaRecord(1L, 13L, 9L, 1L,
        1002L, thirdBlock);
    DRContainerDeltaResponseProto twoRecordResponse =
        drDeltaResponseBuilder(1L, 13L, 11L)
            .addDelta(first.getProtoBufMessage())
            .addDelta(second.getProtoBufMessage())
            .build();
    long maxSerializedBytes = twoRecordResponse.getSerializedSize() - 1L;

    when(drSource.listDRBlockDeltaBatch(1L, 10L, 1000, 0L))
        .thenReturn(DRDeltaSourceResult.ok(
            ContainerProtos.ContainerDataProto.State.OPEN, 13L,
            Arrays.asList(first, second, third), 11L));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();

    subject.getDRContainerDeltaBatch(
        drRequest(1L, 10L, maxSerializedBytes), observer);

    DRContainerDeltaResponseProto response = observer.singleResponse();
    assertEquals(1, response.getDeltaCount());
    assertEquals(11L, response.getDelta(0).getBlockCommitSequenceId());
    assertEquals(11L, response.getSourceBlockCommitSequenceId());
    assertTrue(response.getSerializedSize() <= maxSerializedBytes);
  }

  @Test
  void getDRContainerDeltaBatchClampsRequestToConfiguredLimits()
      throws IOException {
    DRContainerReplicationSource drSource = mock(DRContainerReplicationSource.class);
    ContainerDRReplicationConfig config = new ContainerDRReplicationConfig();
    config.setMaxBatchRecords(2);
    config.setMaxBatchBytes(42L);
    config.setMaxBatchSerializedBytes(1024L);
    when(drSource.listDRBlockDeltaBatch(1L, 10L, 2, 42L))
        .thenReturn(DRDeltaSourceResult.noNewDeltas(
            ContainerProtos.ContainerDataProto.State.OPEN, 10L));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, config);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();
    DRContainerDeltaRequestProto request = DRContainerDeltaRequestProto
        .newBuilder()
        .setContainerID(1L)
        .setFromBlockCommitSequenceId(10L)
        .setMaxRecords(1000)
        .setMaxBytes(1000L)
        .setMaxSerializedBytes(10000L)
        .build();

    subject.getDRContainerDeltaBatch(request, observer);

    observer.singleResponse();
    verify(drSource).listDRBlockDeltaBatch(1L, 10L, 2, 42L);
  }

  @Test
  void getDRContainerDeltaBatchRejectsRecordAboveTransportLimit()
      throws IOException {
    DRContainerReplicationSource drSource =
        mock(DRContainerReplicationSource.class);
    ContainerProtos.BlockData oversizedBlock = ContainerProtos.BlockData
        .newBuilder()
        .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
            .setContainerID(1L)
            .setLocalID(7L)
            .setBlockCommitSequenceId(11L))
        .setSize(1L)
        .addChunks(ContainerProtos.ChunkInfo.newBuilder()
            .setChunkName("chunk")
            .setOffset(0L)
            .setLen(1L)
            .setChecksumData(ContainerProtos.ChecksumData.newBuilder()
                .setType(ContainerProtos.ChecksumType.NONE)
                .setBytesPerChecksum(1)
                .addChecksums(ByteString.copyFrom(new byte[
                    (int)ContainerDRReplicationConfig
                        .MAX_GRPC_RESPONSE_BYTES]))))
        .build();
    DRBlockDeltaRecord delta = new DRBlockDeltaRecord(1L, 11L, 7L, 1L,
        1000L, oversizedBlock);
    when(drSource.listDRBlockDeltaBatch(1L, 10L, 1000, 0L))
        .thenReturn(DRDeltaSourceResult.ok(
            ContainerProtos.ContainerDataProto.State.OPEN, 11L,
            Collections.singletonList(delta), 11L));
    GrpcReplicationService subject =
        new GrpcReplicationService(mock(ContainerImporter.class), Runnable::run, drSource, null);
    CapturingDRDeltaObserver observer = new CapturingDRDeltaObserver();

    subject.getDRContainerDeltaBatch(drRequest(1L, 10L), observer);

    assertTrue(observer.responses.isEmpty());
    assertTrue(observer.error instanceof IOException);
    assertTrue(observer.error.getMessage().contains(
        "exceeds the gRPC response limit"));
  }

  private static DRContainerDeltaRequestProto drRequest(long containerID,
      long fromBCSID) {
    return drRequest(containerID, fromBCSID, 0L);
  }

  private static DRContainerDeltaRequestProto drRequest(long containerID,
      long fromBCSID, long maxSerializedBytes) {
    DRContainerDeltaRequestProto.Builder builder =
        DRContainerDeltaRequestProto.newBuilder()
            .setContainerID(containerID)
            .setFromBlockCommitSequenceId(fromBCSID);
    if (maxSerializedBytes > 0) {
      builder.setMaxSerializedBytes(maxSerializedBytes);
    }
    return builder.build();
  }

  private static DRFetchBlockRequestProto drBlockRequest() {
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
            .setSize(0L))
        .build();
  }

  private static DRContainerDeltaResponseProto.Builder drDeltaResponseBuilder(
      long containerID, long sourceBCSID, long oldestAvailableBCSID) {
    return DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(DRContainerDeltaResponseProto.Status.DR_DELTA_OK)
        .setSourceContainerState(ContainerProtos.ContainerDataProto.State.OPEN)
        .setSourceBlockCommitSequenceId(sourceBCSID)
        .setOldestAvailableDeltaBlockCommitSequenceId(oldestAvailableBCSID);
  }

  private static ContainerProtos.BlockData largeMetadataBlock(long containerID,
      long localID, long blockCommitSequenceId) {
    return ContainerProtos.BlockData.newBuilder()
        .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
            .setContainerID(containerID)
            .setLocalID(localID)
            .setBlockCommitSequenceId(blockCommitSequenceId))
        .setSize(1L)
        .addMetadata(ContainerProtos.KeyValue.newBuilder()
            .setKey("name")
            .setValue(String.join("", Collections.nCopies(1024, "x"))))
        .build();
  }

  private static DRBlockDeltaRecord deltaRecord(long containerID,
      long blockCommitSequenceId, long localID, long committedLength,
      long putBlockTime) {
    return new DRBlockDeltaRecord(containerID, blockCommitSequenceId, localID,
        committedLength, putBlockTime,
        ContainerProtos.BlockData.newBuilder()
            .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
                .setContainerID(containerID)
                .setLocalID(localID)
                .setBlockCommitSequenceId(blockCommitSequenceId))
            .setSize(committedLength)
            .build());
  }

  private static final class CapturingDRDeltaObserver
      implements StreamObserver<DRContainerDeltaResponseProto> {
    private final List<DRContainerDeltaResponseProto> responses =
        new java.util.ArrayList<>();
    private boolean completed;
    private Throwable error;

    @Override
    public void onNext(DRContainerDeltaResponseProto value) {
      responses.add(value);
    }

    @Override
    public void onError(Throwable throwable) {
      error = throwable;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }

    private DRContainerDeltaResponseProto singleResponse() {
      if (error != null) {
        throw new AssertionError(error);
      }
      assertEquals(1, responses.size());
      return responses.get(0);
    }
  }

  private static final class CapturingDRChecksumObserver
      implements StreamObserver<DRContainerChecksumResponseProto> {
    private DRContainerChecksumResponseProto response;
    private boolean completed;
    private Throwable error;

    @Override
    public void onNext(DRContainerChecksumResponseProto value) {
      response = value;
    }

    @Override
    public void onError(Throwable throwable) {
      error = throwable;
    }

    @Override
    public void onCompleted() {
      completed = true;
    }

    private DRContainerChecksumResponseProto singleResponse() {
      if (error != null) {
        throw new AssertionError(error);
      }
      assertNotNull(response);
      return response;
    }
  }
}
