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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.container.replication.DRBlockUnavailableException;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.util.Time;

/**
 * Fetches one committed DR full block from assignment source replicas.
 *
 * <p>The scheduler keeps delta selection and byte selection separate: the
 * preferred source is tried first for locality, then other assignment sources
 * are tried for availability. A malformed or incomplete block stream is treated
 * as a source-local failure and the whole block fetch restarts from chunk 0 on
 * the next source.</p>
 */
public class ContainerDRBlockFetchScheduler {
  private final DRBlockStream stream;
  private final long maxResponseBytes;
  private final Duration attemptTimeout;
  private final Duration totalTimeout;

  public ContainerDRBlockFetchScheduler(DRBlockStream stream,
      long maxResponseBytes) {
    this(stream, maxResponseBytes,
        ContainerDRReplicationConfig.DEFAULT_BLOCK_FETCH_ATTEMPT_TIMEOUT,
        ContainerDRReplicationConfig.DEFAULT_BLOCK_FETCH_TIMEOUT);
  }

  public ContainerDRBlockFetchScheduler(DRBlockStream stream,
      long maxResponseBytes, Duration attemptTimeout, Duration totalTimeout) {
    this.stream = stream;
    this.maxResponseBytes = maxResponseBytes;
    this.attemptTimeout = attemptTimeout;
    this.totalTimeout = totalTimeout;
  }

  public void fetchBlock(List<DatanodeDetails> sources,
      DatanodeDetails preferredSource, long containerID, long assignmentEpoch,
      ContainerProtos.BlockData blockData,
      ContainerDRBlockPayloadWriter writer) throws IOException {
    IOException lastFailure = null;
    List<DatanodeDetails> orderedSources = orderedSources(sources, preferredSource);
    int unavailableSources = 0;
    long deadline = Time.monotonicNow() + totalTimeout.toMillis();
    for (DatanodeDetails source : orderedSources) {
      long remaining = deadline - Time.monotonicNow();
      if (remaining <= 0) {
        break;
      }
      try {
        BlockWriteState state = new BlockWriteState(containerID, assignmentEpoch, blockData, writer);
        Duration timeout = Duration.ofMillis(Math.min(
            attemptTimeout.toMillis(), remaining));
        stream.fetchBlock(source, request(containerID, assignmentEpoch,
            blockData), state::accept, timeout);
        state.assertComplete();
        return;
      } catch (IOException ex) {
        lastFailure = ex;
        if (ex instanceof DRBlockUnavailableException) {
          unavailableSources++;
        }
      }
    }
    if (!orderedSources.isEmpty() && unavailableSources == orderedSources.size()) {
      throw new DRBlockUnavailableException("All DR block sources are unavailable for container " +
          containerID + " localID " + blockData.getBlockID().getLocalID(), lastFailure);
    }
    if (Time.monotonicNow() >= deadline) {
      throw new IOException("Timed out fetching DR block for container " +
          containerID + " after " + totalTimeout.toMillis() + "ms",
          lastFailure);
    }
    throw lastFailure == null ? new IOException("No DR block source " +
        "datanodes for container " + containerID) :
        new IOException("Failed to fetch DR block for container " + containerID + ": " + lastFailure.getMessage(),
            lastFailure);
  }

  public void release(DRStartTargetContainerReplicationCommand command) {
    stream.release(command);
  }

  private ContainerProtos.DRFetchBlockRequestProto request(long containerID,
      long assignmentEpoch, ContainerProtos.BlockData blockData) {
    ContainerProtos.DRFetchBlockRequestProto.Builder builder =
        ContainerProtos.DRFetchBlockRequestProto.newBuilder()
            .setContainerID(containerID)
            .setAssignmentEpoch(assignmentEpoch)
            .setBlockData(blockData);
    if (maxResponseBytes > 0) {
      builder.setMaxResponseBytes(maxResponseBytes);
    }
    return builder.build();
  }

  private static List<DatanodeDetails> orderedSources(
      List<DatanodeDetails> sources, DatanodeDetails preferredSource) {
    List<DatanodeDetails> ordered = new ArrayList<>();
    if (preferredSource != null) {
      ordered.add(preferredSource);
    }
    if (sources != null) {
      for (DatanodeDetails source : sources) {
        if (source != null && !ordered.contains(source)) {
          ordered.add(source);
        }
      }
    }
    return ordered;
  }

  /**
   * Keep track of the block chunks that have been applied.
   */
  private static final class BlockWriteState {
    private final long containerID;
    private final long assignmentEpoch;
    private final ContainerProtos.BlockData blockData;
    private final ContainerDRBlockPayloadWriter writer;
    private int nextChunkIndex;
    private boolean endOfBlock;

    private BlockWriteState(long containerID, long assignmentEpoch,
        ContainerProtos.BlockData blockData,
        ContainerDRBlockPayloadWriter writer) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
      this.blockData = blockData;
      this.writer = writer;
    }

    private void accept(ContainerProtos.DRFetchBlockResponseProto response)
        throws IOException {
      if (endOfBlock) {
        throw new IOException("DR block stream returned data after end of " +
            "block for container " + containerID);
      }
      if (response.getContainerID() != containerID ||
          response.getAssignmentEpoch() != assignmentEpoch ||
          !response.getBlockID().equals(blockData.getBlockID())) {
        throw new IOException("DR block stream response does not match " +
            "container " + containerID + " assignment epoch " +
            assignmentEpoch);
      }
      for (ContainerProtos.DRChunkPayloadProto payload : response.getChunkList()) {
        if (nextChunkIndex >= blockData.getChunksCount()) {
          throw new IOException("DR block stream returned extra chunk for " +
              "container " + containerID);
        }
        ContainerProtos.ChunkInfo expected = blockData.getChunks(nextChunkIndex);
        if (!payload.getBlockID().equals(blockData.getBlockID()) ||
            !payload.getChunkData().equals(expected)) {
          throw new IOException("DR block stream returned chunk out of order " +
              "for container " + containerID);
        }
        writer.write(payload);
        nextChunkIndex++;
      }
      if (response.getEndOfBlock()) {
        endOfBlock = true;
      }
    }

    private void assertComplete() throws IOException {
      if (!endOfBlock) {
        throw new IOException("DR block stream ended without end-of-block " +
            "marker for container " + containerID);
      }
      if (nextChunkIndex != blockData.getChunksCount()) {
        throw new IOException("DR block stream returned " + nextChunkIndex +
            " chunks for container " + containerID + ", expected " +
            blockData.getChunksCount());
      }
    }
  }
}
