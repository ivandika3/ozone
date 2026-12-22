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

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdds.client.BlockID;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.keyvalue.ContainerTestVersionInfo;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerIntegrityTestBase;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestDRContainerChecksumCalculator
    extends KeyValueContainerIntegrityTestBase {

  private static Stream<ContainerTestVersionInfo> layouts() {
    return Stream.of(
        new ContainerTestVersionInfo(OzoneConsts.SCHEMA_V3,
            ContainerLayoutVersion.FILE_PER_CHUNK),
        new ContainerTestVersionInfo(OzoneConsts.SCHEMA_V3,
            ContainerLayoutVersion.FILE_PER_BLOCK));
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumIsStableAndIgnoresOrphanFiles(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(101L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());

    DRContainerChecksumInfo before = subject.calculate(container);
    DRContainerChecksumInfo repeated = subject.calculate(container);
    File orphan = new File(container.getContainerData().getChunksPath(),
        "orphan-block-file");
    Files.write(orphan.toPath(), "orphan".getBytes(StandardCharsets.UTF_8));
    DRContainerChecksumInfo afterOrphan =
        subject.calculate(container);

    assertThat(repeated).isEqualTo(before);
    assertThat(afterOrphan).isEqualTo(before);
    assertThat(FileUtil.fullyDelete(orphan)).isTrue();
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumDoesNotReadReferencedBytes(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(102L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);

    BlockData block = firstLiveBlock(container.getContainerData());
    ContainerProtos.ChunkInfo chunk = block.getChunks().get(0);
    File chunkFile = getChunkLayout().getChunkFile(
        container.getContainerData(), block.getBlockID(), chunk.getChunkName());
    long physicalOffset = getChunkLayout() == ContainerLayoutVersion.FILE_PER_BLOCK
        ? chunk.getOffset() : 0L;
    try (RandomAccessFile file = new RandomAccessFile(chunkFile, "rw")) {
      file.seek(physicalOffset);
      file.write(file.read() ^ 0xff);
    }

    assertThat(subject.calculate(container)).isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumChangesWhenChunkChecksumChanges(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(110L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    List<ContainerProtos.ChunkInfo> chunks =
        new ArrayList<>(block.getChunks());
    chunks.set(0, chunks.get(0).toBuilder()
        .setChecksumData(chunks.get(0).getChecksumData().toBuilder()
            .clearChecksums()
            .addChecksums(ByteString.copyFromUtf8("different")))
        .build());
    block.setChunks(chunks);
    persistBlock(data, block);

    assertThat(subject.calculate(container)).isNotEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumChangesWhenChunkOrderChanges(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(111L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    List<ContainerProtos.ChunkInfo> chunks =
        new ArrayList<>(block.getChunks());
    ContainerProtos.ChunkInfo first = chunks.get(0);
    chunks.set(0, chunks.get(1));
    chunks.set(1, first);
    block.setChunks(chunks);
    persistBlock(data, block);

    assertThat(subject.calculate(container)).isNotEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumChangesForExtraLiveBlock(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(103L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData extra = new BlockData(new BlockID(data.getContainerID(), 99L));
    extra.setBlockCommitSequenceId(data.getBlockCommitSequenceId());
    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      db.getStore().getBlockDataTable().put(data.getBlockKey(99L), extra);
    }

    assertThat(subject.calculate(container)).isNotEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumIgnoresBlockReplicaIndexForRatis(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(104L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    ContainerProtos.BlockData changed = block.getProtoBufMessage().toBuilder()
        .setBlockID(block.getBlockID().getDatanodeBlockIDProtobuf().toBuilder()
            .setReplicaIndex(3))
        .build();
    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      db.getStore().getBlockDataTable().put(
          data.getBlockKey(block.getLocalID()),
          BlockData.getFromProtoBuf(changed));
    }

    assertThat(subject.calculate(container)).isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumIgnoresGenericBlockMetadata(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(107L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    block.addMetadata("local-only", "value");
    persistBlock(data, block);

    assertThat(subject.calculate(container)).isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumIgnoresGenericChunkMetadata(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(108L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    List<ContainerProtos.ChunkInfo> chunks =
        new ArrayList<>(block.getChunks());
    chunks.set(0, chunks.get(0).toBuilder()
        .addMetadata(ContainerProtos.KeyValue.newBuilder()
            .setKey("local-only")
            .setValue("value"))
        .build());
    block.setChunks(chunks);
    persistBlock(data, block);

    assertThat(subject.calculate(container)).isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void checksumTreatsAbsentAndEmptyStripeChecksumAsEquivalent(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(109L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before = subject.calculate(container);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    List<ContainerProtos.ChunkInfo> chunks =
        new ArrayList<>(block.getChunks());
    chunks.set(0, chunks.get(0).toBuilder()
        .setStripeChecksum(ByteString.EMPTY)
        .build());
    block.setChunks(chunks);
    persistBlock(data, block);

    assertThat(subject.calculate(container)).isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumIgnoresLiveBlocksWithoutEofDelta(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(112L);
    KeyValueContainerData data = container.getContainerData();
    prepareEofHistory(data, 7L, 10L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before =
        subject.calculateSource(container, 10L, 12L, 1);

    BlockData nonEof = new BlockData(new BlockID(data.getContainerID(), 99L));
    nonEof.setBlockCommitSequenceId(12L);
    persistBlock(data, nonEof);

    assertThat(subject.calculateSource(container, 10L, 12L, 1))
        .isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumUsesImmutableEofSnapshot(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(113L);
    KeyValueContainerData data = container.getContainerData();
    prepareEofHistory(data, 7L, 10L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before =
        subject.calculateSource(container, 10L, 12L, 1);
    BlockData block = firstLiveBlock(data);
    List<ContainerProtos.ChunkInfo> chunks = new ArrayList<>(block.getChunks());
    chunks.set(0, chunks.get(0).toBuilder()
        .setChunkName("changed-after-eof")
        .build());
    block.setChunks(chunks);
    persistBlock(data, block);

    assertThat(subject.calculateSource(container, 10L, 12L, 1))
        .isEqualTo(before);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void targetChecksumDerivesValidationBcsidFromLiveBlocks(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(114L);
    KeyValueContainerData data = container.getContainerData();
    BlockData block = firstLiveBlock(data);
    block.setBlockCommitSequenceId(11L);
    persistBlock(data, block);

    DRContainerChecksumInfo checksum =
        new DRContainerChecksumCalculator(getConf())
            .calculateTarget(container, 12L, 1);

    assertThat(checksum.getValidationBlockCommitSequenceId()).isEqualTo(11L);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void targetChecksumRejectsBlockBcsidAboveFinalBcsid(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(121L);
    BlockData block = firstLiveBlock(container.getContainerData());
    block.setBlockCommitSequenceId(13L);
    persistBlock(container.getContainerData(), block);

    assertThatThrownBy(() ->
        new DRContainerChecksumCalculator(getConf())
            .calculateTarget(container, 12L, 1))
        .isInstanceOf(DRContainerChecksumMismatchException.class)
        .hasMessageContaining("validation BCSID 13")
        .hasMessageContaining("final BCSID 12");
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumRejectsValidationBcsidAboveFinalBcsid(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(122L);

    assertThatThrownBy(() ->
        new DRContainerChecksumCalculator(getConf())
            .calculateSource(container, 13L, 12L, 1))
        .isInstanceOf(DRContainerChecksumMismatchException.class)
        .hasMessageContaining("validation BCSID 13")
        .hasMessageContaining("final BCSID 12");
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumRejectsNegativeValidationBcsid(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(123L);

    assertThatThrownBy(() ->
        new DRContainerChecksumCalculator(getConf())
            .calculateSource(container, -1L, 12L, 1))
        .isInstanceOf(DRContainerChecksumMismatchException.class)
        .hasMessageContaining("validation BCSID -1")
        .hasMessageContaining("final BCSID 12");
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void emptyTargetUsesZeroValidationBcsid(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createContainerWithBlocks(119L, 0, 1, true);
    container.getContainerData().updateBlockCommitSequenceId(12L);
    container.close();

    DRContainerChecksumInfo checksum =
        new DRContainerChecksumCalculator(getConf())
            .calculateTarget(container, 12L, 1);

    assertThat(checksum.getValidationBlockCommitSequenceId()).isZero();
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumExcludesDeletedOrOverwrittenEofBlocks(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(115L);
    KeyValueContainerData data = container.getContainerData();
    List<BlockData> blocks = prepareEofHistory(data, 7L, 10L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());
    DRContainerChecksumInfo before =
        subject.calculateSource(container, 10L, 12L, 1);

    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      db.getStore().getBlockDataTable().delete(
          data.getBlockKey(blocks.get(0).getLocalID()));
    }
    DRContainerChecksumInfo afterDelete =
        subject.calculateSource(container, 10L, 12L, 1);
    blocks.get(0).setBlockCommitSequenceId(11L);
    persistBlock(data, blocks.get(0));

    assertThat(afterDelete).isNotEqualTo(before);
    assertThat(subject.calculateSource(container, 10L, 12L, 1))
        .isEqualTo(afterDelete);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumRejectsMissingOrStaleEofHistory(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer missing = createClosedContainer(116L);
    DRContainerChecksumCalculator subject =
        new DRContainerChecksumCalculator(getConf());

    assertThatThrownBy(() ->
        subject.calculateSource(missing, 10L, 12L, 1))
        .isInstanceOf(java.io.IOException.class)
        .hasMessageContaining("no retained EOF delta history");

    KeyValueContainer stale = createClosedContainer(117L);
    prepareEofHistory(stale.getContainerData(), 7L, 10L);
    assertThatThrownBy(() ->
        subject.calculateSource(stale, 7L, 12L, 1))
        .isInstanceOf(java.io.IOException.class)
        .hasMessageContaining("latest retained EOF delta BCSID 10")
        .hasMessageContaining("validation BCSID 7");
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumRejectsCleanedEofHistory(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(120L);
    KeyValueContainerData data = container.getContainerData();
    prepareEofHistory(data, 7L, 10L);
    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      assertThat(DRBlockDeltaCleaner.deleteAll(db, data)).isTrue();
    }

    assertThatThrownBy(() ->
        new DRContainerChecksumCalculator(getConf())
            .calculateSource(container, 10L, 12L, 1))
        .isInstanceOf(java.io.IOException.class)
        .hasMessageContaining("EOF delta history was cleaned through BCSID 10");
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void sourceChecksumRejectsDeltaWhoseBlockDataHasDifferentIdentity(
      ContainerTestVersionInfo versionInfo) throws Exception {
    initTestData(versionInfo);
    KeyValueContainer container = createClosedContainer(118L);
    KeyValueContainerData data = container.getContainerData();
    List<BlockData> blocks = prepareEofHistory(data, 7L, 10L);
    BlockData first = blocks.get(0);
    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      db.getStore().getDRBlockDeltaTable().put(
          data.getDRBlockDeltaKey(7L, first.getLocalID()),
          new DRBlockDeltaRecord(data.getContainerID(), 7L,
              first.getLocalID(), first.getSize(), 1L,
              blocks.get(1).getProtoBufMessage()));
    }

    assertThatThrownBy(() ->
        new DRContainerChecksumCalculator(getConf())
            .calculateSource(container, 10L, 12L, 1))
        .isInstanceOf(java.io.IOException.class)
        .hasMessageContaining("does not match its embedded block identity");
  }

  private KeyValueContainer createClosedContainer(long containerID)
      throws Exception {
    KeyValueContainer container = createContainerWithBlocks(containerID, 2, 1, true);
    container.getContainerData().updateBlockCommitSequenceId(12L);
    container.close();
    return container;
  }

  private BlockData firstLiveBlock(KeyValueContainerData data)
      throws Exception {
    try (DBHandle db = BlockUtils.getDB(data, getConf());
        BlockIterator<BlockData> blocks = db.getStore().getBlockIterator(
            data.getContainerID(), data.getUnprefixedKeyFilter())) {
      return blocks.nextBlock();
    }
  }

  private List<BlockData> prepareEofHistory(KeyValueContainerData data,
      long... blockCommitSequenceIds) throws Exception {
    List<BlockData> blocks = new ArrayList<>();
    try (DBHandle db = BlockUtils.getDB(data, getConf());
        BlockIterator<BlockData> iterator = db.getStore().getBlockIterator(
            data.getContainerID(), data.getUnprefixedKeyFilter())) {
      while (iterator.hasNext()) {
        blocks.add(iterator.nextBlock());
      }
    }
    blocks.sort(java.util.Comparator.comparingLong(BlockData::getLocalID));
    assertThat(blocks).hasSize(blockCommitSequenceIds.length);
    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      for (int i = 0; i < blocks.size(); i++) {
        BlockData block = blocks.get(i);
        long bcsId = blockCommitSequenceIds[i];
        block.setBlockCommitSequenceId(bcsId);
        db.getStore().getBlockDataTable().put(
            data.getBlockKey(block.getLocalID()), block);
        db.getStore().getDRBlockDeltaTable().put(
            data.getDRBlockDeltaKey(bcsId, block.getLocalID()),
            new DRBlockDeltaRecord(data.getContainerID(), bcsId,
                block.getLocalID(), block.getSize(), 1L,
                block.getProtoBufMessage()));
      }
    }
    return blocks;
  }

  private void persistBlock(KeyValueContainerData data, BlockData block)
      throws Exception {
    try (DBHandle db = BlockUtils.getDB(data, getConf())) {
      db.getStore().getBlockDataTable().put(
          data.getBlockKey(block.getLocalID()), block);
    }
  }
}
