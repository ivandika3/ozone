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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;

/**
 * Calculates a deterministic checksum used to compare a closed source
 * container replica with its DR target replica before promotion.
 *
 * <p>On a target, the checksum covers every live block at or below the
 * validation BCSID. On a source, it covers immutable EOF delta snapshots only
 * when the exact local-ID and BCSID version remains live. This deliberately
 * excludes trailing or interleaved non-EOF PutBlocks, which incremental DR
 * does not replicate because they are not user-visible. It also makes a
 * deleted or overwritten EOF block differ from the target instead of
 * resurrecting stale delta history. DR
 * replication verifies checksum-bearing chunk payloads when it reads them from
 * a source replica and again before it writes them to the target replica. This
 * checksum then confirms that the closed source and target have the same
 * committed block and chunk information without rereading every chunk file.
 *
 * <p>For each live block, the checksum includes:
 * <ul>
 *   <li>the local ID, block commit sequence ID, and size;</li>
 *   <li>the chunk name, offset, length, checksum data, and stripe checksum for
 *       every referenced chunk.</li>
 * </ul>
 *
 * <p>Chunks using {@code ChecksumType.NONE} contribute their normal chunk
 * information, including the checksum type, but no byte-level checksum. A
 * client that writes such chunks accepts that promotion validation cannot
 * independently prove their payload bytes remain equal after the DR write.
 *
 * <p>Version 1 deliberately excludes replica-local or extensible information:
 * block replica index, storage type, flags, and generic block and chunk
 * metadata. Such values can differ because of placement, optional-field
 * defaults, or software changes without changing the committed data. If a
 * future field becomes necessary to read or recover the data, it must be added
 * in a new checksum version rather than changing the version 1 encoding.
 *
 * <p>Live block records are read using the container's unprefixed key filter.
 * Deleting block records are therefore excluded. Files that are not
 * referenced by a live block record are also excluded. In particular, an
 * orphan chunk or block file does not cause validation to fail, because DR
 * promotion validation is intended to prevent loss of committed data rather
 * than require removal of every previously deleted block.
 *
 * <p>The result is independent of DB iteration order. Blocks are ordered by
 * local ID. Chunk order is retained because it determines the order in which
 * a client reads block data.
 * Variable-length values are prefixed with their length, so different
 * sequences of fields cannot produce the same input merely by concatenation.
 * The checksum format name and version are included to distinguish this
 * encoding from future versions.
 *
 * <p>The container read lock is held while the live block records and their
 * chunk information are read. Callers must still verify that the source and DR
 * replicas are closed. Source and target entry points verify the expected
 * physical final BCSID separately from the validation BCSID encoded in the
 * checksum.
 */
public final class DRContainerChecksumCalculator {
  private static final byte[] FORMAT =
      "OZONE_DR_CONTAINER_DATA_CHECKSUM".getBytes(StandardCharsets.US_ASCII);
  private final ConfigurationSource configuration;

  public DRContainerChecksumCalculator(ConfigurationSource configuration) {
    this.configuration = configuration;
  }

  /**
   * Selects the highest checksum version supported by both replicas. A newer
   * replica supports calculating all earlier checksum versions.
   *
   * @param targetCurrentVersion current version advertised by the target
   * @return the selected checksum version
   * @throws IOException if the target version predates the initial version
   */
  public static int selectChecksumVersion(int targetCurrentVersion)
      throws IOException {
    if (targetCurrentVersion <
        DRContainerChecksumVersion.VERSION_1.toProtoValue()) {
      throw new IOException("Unsupported DR container checksum version " +
          targetCurrentVersion);
    }
    return Math.min(DRContainerChecksumVersion.CURRENT_VERSION,
        targetCurrentVersion);
  }

  public DRContainerChecksumInfo calculate(KeyValueContainer container)
      throws IOException, InterruptedException {
    return calculate(container,
        DRContainerChecksumVersion.CURRENT_VERSION);
  }

  /**
   * Calculates the checksum using the negotiated encoding version.
   *
   * @param container closed source or DR target container
   * @param checksumVersion negotiated checksum encoding version
   * @return the calculated checksum and its identifying information
   * @throws IOException if the version is unsupported or container data cannot
   *     be read
   * @throws InterruptedException if checksum calculation is interrupted
   */
  public DRContainerChecksumInfo calculate(KeyValueContainer container,
      int checksumVersion)
      throws IOException, InterruptedException {
    long bcsId = container.getContainerData().getBlockCommitSequenceId();
    return calculateTarget(container, bcsId, checksumVersion);
  }

  /**
   * Calculates a source checksum from retained EOF delta snapshots.
   *
   * @param validationBlockCommitSequenceId latest retained EOF delta expected
   *     to be included in validation
   * @param finalBlockCommitSequenceId physical BCSID of the closed source
   */
  public DRContainerChecksumInfo calculateSource(KeyValueContainer container,
      long validationBlockCommitSequenceId,
      long finalBlockCommitSequenceId, int checksumVersion)
      throws IOException, InterruptedException {
    validateChecksumVersion(checksumVersion);
    container.readLockInterruptibly();
    try {
      KeyValueContainerData data = container.getContainerData();
      validateFinalBlockCommitSequenceId(data, finalBlockCommitSequenceId, "source");
      validateBlockCommitSequenceIdRange(data,
          validationBlockCommitSequenceId, finalBlockCommitSequenceId);
      List<BlockData> finalizedBlocks = readSourceEofBlocks(data, validationBlockCommitSequenceId);
      return calculate(data, validationBlockCommitSequenceId,
          finalBlockCommitSequenceId, checksumVersion, finalizedBlocks);
    } finally {
      container.readUnlock();
    }
  }

  /**
   * Calculates a target checksum from every live block. The validation BCSID
   * is the highest BCSID found in the same block-table scan, or zero when the
   * target has no live blocks.
   *
   * @param finalBlockCommitSequenceId physical BCSID adopted from the source
   */
  public DRContainerChecksumInfo calculateTarget(KeyValueContainer container,
      long finalBlockCommitSequenceId, int checksumVersion)
      throws IOException, InterruptedException {
    validateChecksumVersion(checksumVersion);
    container.readLockInterruptibly();
    try {
      KeyValueContainerData data = container.getContainerData();
      validateFinalBlockCommitSequenceId(data,
          finalBlockCommitSequenceId, "target");
      List<BlockData> blocks = readLiveBlocks(data);
      long validationBlockCommitSequenceId = 0L;
      // Derive the validationBlockCommitSequenceId from the largest local blockCommitSequenceId.
      // The source datanode may have trailing EOF=false blocks which are not replicated (by design).
      // If the source datanode included these trailing EOF=false blocks in its checksum, the
      // validation would fail even though the EOF=true blocks are replicated.
      for (BlockData block : blocks) {
        validationBlockCommitSequenceId = Math.max(
            validationBlockCommitSequenceId, block.getBlockCommitSequenceId());
      }
      validateBlockCommitSequenceIdRange(data,
          validationBlockCommitSequenceId, finalBlockCommitSequenceId);
      return calculate(data, validationBlockCommitSequenceId,
          finalBlockCommitSequenceId, checksumVersion, blocks);
    } finally {
      container.readUnlock();
    }
  }

  private static void validateChecksumVersion(int checksumVersion)
      throws IOException {
    if (checksumVersion !=
        DRContainerChecksumVersion.VERSION_1.toProtoValue()) {
      throw new IOException("Unsupported DR container checksum version " +
          checksumVersion);
    }
  }

  private static void validateFinalBlockCommitSequenceId(
      KeyValueContainerData data, long expected, String replica)
      throws IOException {
    if (data.getBlockCommitSequenceId() != expected) {
      throw new DRContainerChecksumMismatchException(
          "DR " + replica + " container " +
          data.getContainerID() + " has final BCSID " +
          data.getBlockCommitSequenceId() + ", expected " + expected);
    }
  }

  private static void validateBlockCommitSequenceIdRange(
      KeyValueContainerData data, long validationBlockCommitSequenceId,
      long finalBlockCommitSequenceId) throws IOException {
    if (validationBlockCommitSequenceId < 0L ||
        validationBlockCommitSequenceId > finalBlockCommitSequenceId) {
      throw new DRContainerChecksumMismatchException(
          "DR container " + data.getContainerID() + " validation BCSID " +
          validationBlockCommitSequenceId +
          " must be between 0 and final BCSID " +
          finalBlockCommitSequenceId);
    }
  }

  private DRContainerChecksumInfo calculate(KeyValueContainerData data,
      long validationBlockCommitSequenceId,
      long finalBlockCommitSequenceId, int checksumVersion,
      List<BlockData> blocks) {
    blocks.sort(Comparator.comparingLong(BlockData::getLocalID));
    ChecksumWriter writer = new ChecksumWriter();
    writer.writeBytes(FORMAT);
    writer.writeInt(checksumVersion);
    writer.writeLong(data.getContainerID());
    writer.writeLong(validationBlockCommitSequenceId);
    writer.writeInt(blocks.size());
    for (BlockData block : blocks) {
      writeBlock(writer, block);
    }
    return new DRContainerChecksumInfo(data.getContainerID(),
        validationBlockCommitSequenceId, finalBlockCommitSequenceId,
        checksumVersion, writer.finish());
  }

  private List<BlockData> readSourceEofBlocks(KeyValueContainerData data,
      long validationBlockCommitSequenceId) throws IOException {
    Map<Long, BlockData> liveBlocks = new HashMap<>();
    // We get the live (non-deleted) blocks from all container
    for (BlockData block : readLiveBlocks(data)) {
      liveBlocks.put(block.getLocalID(), block);
    }
    List<BlockData> blocks = new ArrayList<>();
    long latestRetainedEofBcsId = 0L;
    try (DBHandle db = BlockUtils.getDB(data, configuration);
        BlockIterator<DRBlockDeltaRecord> iterator = db.getStore().getBlockDeltaIterator(data.getContainerID())) {
      Long latestCleanedEofBcsId = db.getStore().getMetadataTable().get(
          data.getDRLatestEofBcsIdKey());
      // Compare the block deltas and the live blocks and only include delta block that has a corresponding live block.
      while (iterator.hasNext()) {
        DRBlockDeltaRecord delta = iterator.nextBlock();
        validateDeltaIdentity(data, delta);
        latestRetainedEofBcsId = Math.max(latestRetainedEofBcsId, delta.getBlockCommitSequenceId());
        BlockData live = liveBlocks.get(delta.getLocalID());
        if (live != null && live.getBlockCommitSequenceId() == delta.getBlockCommitSequenceId()) {
          blocks.add(BlockData.getFromProtoBuf(delta.getBlockData()));
        }
      }
      if (latestCleanedEofBcsId != null &&
          latestCleanedEofBcsId > latestRetainedEofBcsId) {
        throw new DRContainerChecksumMismatchException(
            "DR source container " + data.getContainerID() +
            " EOF delta history was cleaned through BCSID " +
            latestCleanedEofBcsId);
      }
    }
    // Detect if the source DR delta was deleted (e.g. due to retention)
    if (validationBlockCommitSequenceId > 0L && latestRetainedEofBcsId == 0L) {
      throw new DRContainerChecksumMismatchException(
          "DR source container " + data.getContainerID() +
          " has no retained EOF delta history for validation BCSID " +
          validationBlockCommitSequenceId);
    }
    // The last delta for the source DN should be the same as the last delta for the host DN
    if (latestRetainedEofBcsId != validationBlockCommitSequenceId) {
      throw new DRContainerChecksumMismatchException(
          "DR source container " + data.getContainerID() +
          " latest retained EOF delta BCSID " + latestRetainedEofBcsId +
          " does not match validation BCSID " +
          validationBlockCommitSequenceId);
    }
    return blocks;
  }

  private static void validateDeltaIdentity(KeyValueContainerData data,
      DRBlockDeltaRecord delta) throws IOException {
    ContainerProtos.BlockData blockData = delta.getBlockData();
    if (delta.getContainerID() != data.getContainerID() ||
        blockData.getBlockID().getContainerID() != delta.getContainerID() ||
        blockData.getBlockID().getLocalID() != delta.getLocalID() ||
        blockData.getBlockID().getBlockCommitSequenceId() !=
            delta.getBlockCommitSequenceId()) {
      throw new DRContainerChecksumMismatchException(
          "DR source container " + data.getContainerID() +
          " delta for local ID " + delta.getLocalID() + " at BCSID " +
          delta.getBlockCommitSequenceId() +
          " does not match its embedded block identity");
    }
  }

  private List<BlockData> readLiveBlocks(KeyValueContainerData data)
      throws IOException {
    List<BlockData> blocks = new ArrayList<>();
    try (DBHandle db = BlockUtils.getDB(data, configuration);
        BlockIterator<BlockData> iterator = db.getStore().getBlockIterator(
            data.getContainerID(), data.getUnprefixedKeyFilter())) {
      while (iterator.hasNext()) {
        blocks.add(iterator.nextBlock());
      }
    }
    return blocks;
  }

  private void writeBlock(ChecksumWriter writer, BlockData block) {
    writer.writeLong(block.getLocalID());
    writer.writeLong(block.getBlockCommitSequenceId());
    writer.writeLong(block.getSize());

    List<ContainerProtos.ChunkInfo> chunks = block.getChunks();
    writer.writeInt(chunks.size());
    for (ContainerProtos.ChunkInfo chunk : chunks) {
      writeChunk(writer, chunk);
    }
  }

  private void writeChunk(ChecksumWriter writer,
      ContainerProtos.ChunkInfo chunk) {
    writer.writeString(chunk.getChunkName());
    writer.writeLong(chunk.getOffset());
    writer.writeLong(chunk.getLen());

    ContainerProtos.ChecksumData checksum = chunk.getChecksumData();
    writer.writeInt(checksum.getType().getNumber());
    writer.writeInt(checksum.getBytesPerChecksum());
    writer.writeInt(checksum.getChecksumsCount());
    for (org.apache.ratis.thirdparty.com.google.protobuf.ByteString value
        : checksum.getChecksumsList()) {
      writer.writeBytes(value.toByteArray());
    }
    writer.writeBytes(chunk.getStripeChecksum().toByteArray());
  }

  /**
   * Writes typed values to the message digest using a deterministic binary
   * encoding.
   *
   * <p>Java primitive values are not passed through platform-dependent object
   * serialization. Integers are instead written in fixed-width, big-endian
   * order so the same logical value always contributes the same bytes on every
   * datanode. Strings and byte arrays are length-prefixed to keep adjacent
   * variable-length values unambiguous. For example, {@code ["ab", "c"]} must
   * not contribute the same digest input as {@code ["a", "bc"]}.
   *
   * <p>The {@code number} array is reused for integer encoding. SHA-256 copies
   * bytes passed to {@link MessageDigest#update(byte[], int, int)}, so it is
   * safe to overwrite the array for the next value.
   */
  private static final class ChecksumWriter {
    private final MessageDigest digest;
    private final byte[] number = new byte[Long.BYTES];

    private ChecksumWriter() {
      try {
        digest = MessageDigest.getInstance(DRContainerChecksumInfo.ALGORITHM);
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException(
            DRContainerChecksumInfo.ALGORITHM + " is unavailable", e);
      }
    }

    /**
     * Writes an int as four bytes, most significant byte first.
     *
     * <p>The unsigned right shift operator ({@code >>>}) moves the requested
     * eight-bit section into the least significant byte without propagating
     * the sign bit. Casting to {@code byte} then keeps those lowest eight bits.
     * For example, {@code value >>> 24} selects bits 31-24, while
     * {@code value >>> 8} selects bits 15-8.
     */
    private void writeInt(int value) {
      number[0] = (byte)(value >>> 24);
      number[1] = (byte)(value >>> 16);
      number[2] = (byte)(value >>> 8);
      number[3] = (byte)value;
      digest.update(number, 0, Integer.BYTES);
    }

    /**
     * Writes a long as eight bytes, most significant byte first.
     *
     * <p>Each shift selects the next eight-bit section of the value. The final
     * assignment does not need a shift because casting to {@code byte} keeps
     * bits 7-0. This encoding preserves all bits for both positive and negative
     * values; it does not convert the value to its decimal representation.
     */
    private void writeLong(long value) {
      number[0] = (byte)(value >>> 56);
      number[1] = (byte)(value >>> 48);
      number[2] = (byte)(value >>> 40);
      number[3] = (byte)(value >>> 32);
      number[4] = (byte)(value >>> 24);
      number[5] = (byte)(value >>> 16);
      number[6] = (byte)(value >>> 8);
      number[7] = (byte)value;
      digest.update(number, 0, Long.BYTES);
    }

    private void writeString(String value) {
      writeBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    private void writeBytes(byte[] value) {
      writeInt(value.length);
      writeRaw(value, 0, value.length);
    }

    private void writeRaw(byte[] value, int offset, int length) {
      digest.update(value, offset, length);
    }

    private byte[] finish() {
      return digest.digest();
    }
  }
}
