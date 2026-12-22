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

import java.util.Objects;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.BlockData;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto3Codec;

/**
 * Durable source-side marker for an incrementally replicated block commit.
 */
public final class DRBlockDeltaRecord {
  private static final Codec<DRBlockDeltaRecord> CODEC = new DelegatedCodec<>(
      Proto3Codec.get(ContainerProtos.DRBlockDeltaRecord.getDefaultInstance()),
      DRBlockDeltaRecord::getFromProtoBuf,
      DRBlockDeltaRecord::getProtoBufMessage,
      DRBlockDeltaRecord.class);

  private final long containerID;
  private final long blockCommitSequenceId;
  private final long localID;
  private final long committedLength;
  private final long putBlockTime;
  private final BlockData blockData;

  public DRBlockDeltaRecord(long containerID, long blockCommitSequenceId,
      long localID, long committedLength, long putBlockTime,
      BlockData blockData) {
    this.containerID = containerID;
    this.blockCommitSequenceId = blockCommitSequenceId;
    this.localID = localID;
    this.committedLength = committedLength;
    this.putBlockTime = putBlockTime;
    this.blockData = Objects.requireNonNull(blockData, "blockData");
  }

  public static Codec<DRBlockDeltaRecord> getCodec() {
    return CODEC;
  }

  public static DRBlockDeltaRecord getFromProtoBuf(
      ContainerProtos.DRBlockDeltaRecord record) {
    if (!record.hasBlockData()) {
      throw new IllegalArgumentException(
          "DRBlockDeltaRecord must include BlockData");
    }
    return new DRBlockDeltaRecord(
        record.getContainerID(),
        record.getBlockCommitSequenceId(),
        record.getLocalID(),
        record.getCommittedLength(),
        record.getPutBlockTime(),
        record.getBlockData());
  }

  public ContainerProtos.DRBlockDeltaRecord getProtoBufMessage() {
    return builder().build();
  }

  private ContainerProtos.DRBlockDeltaRecord.Builder builder() {
    return ContainerProtos.DRBlockDeltaRecord.newBuilder()
        .setContainerID(containerID)
        .setBlockCommitSequenceId(blockCommitSequenceId)
        .setLocalID(localID)
        .setCommittedLength(committedLength)
        .setPutBlockTime(putBlockTime)
        .setBlockData(blockData);
  }

  public long getContainerID() {
    return containerID;
  }

  public long getBlockCommitSequenceId() {
    return blockCommitSequenceId;
  }

  public long getLocalID() {
    return localID;
  }

  public long getCommittedLength() {
    return committedLength;
  }

  public long getPutBlockTime() {
    return putBlockTime;
  }

  public BlockData getBlockData() {
    return blockData;
  }
}
