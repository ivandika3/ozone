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

/**
 * Result of applying one target-pulled DR delta batch.
 *
 * <p>The source BCSID describes how far the source's full block delta stream
 * has progressed. The durable BCSID describes only the ordered full block delta
 * prefix that is safe on the target. These values can differ when parallel
 * apply has committed higher block data locally but a lower returned full block
 * delta is still missing. In that case,
 * {@code oldestUnrecoveredPutBlockTime} points at the lowest missing full block
 * delta's PutBlock time and is the timestamp SCM should use for RPO lag.</p>
 */
public final class ContainerDRApplyResult {
  private final long durableBlockCommitSequenceId;
  private final long sourceBlockCommitSequenceId;
  private final long latestSourcePutBlockTime;
  private final long oldestUnrecoveredPutBlockTime;
  private final long bytesApplied;
  private final long blocksApplied;
  private final String message;
  private final String fallbackReason;

  public ContainerDRApplyResult(long durableBlockCommitSequenceId,
      long sourceBlockCommitSequenceId, long latestSourcePutBlockTime,
      long oldestUnrecoveredPutBlockTime, long bytesApplied,
      long blocksApplied, String message) {
    this.durableBlockCommitSequenceId = durableBlockCommitSequenceId;
    this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
    this.latestSourcePutBlockTime = latestSourcePutBlockTime;
    this.oldestUnrecoveredPutBlockTime = oldestUnrecoveredPutBlockTime;
    this.bytesApplied = bytesApplied;
    this.blocksApplied = blocksApplied;
    this.message = message == null ? "" : message;
    this.fallbackReason = "";
  }

  private ContainerDRApplyResult(ContainerDRApplyResult result, String fallbackReason) {
    this.durableBlockCommitSequenceId = result.durableBlockCommitSequenceId;
    this.sourceBlockCommitSequenceId = result.sourceBlockCommitSequenceId;
    this.latestSourcePutBlockTime = result.latestSourcePutBlockTime;
    this.oldestUnrecoveredPutBlockTime = result.oldestUnrecoveredPutBlockTime;
    this.bytesApplied = result.bytesApplied;
    this.blocksApplied = result.blocksApplied;
    this.message = result.message;
    this.fallbackReason = fallbackReason == null ? "" : fallbackReason;
  }

  /** Returns a result with the given fallback reason and the same completed batch progress. */
  public ContainerDRApplyResult withFallbackRequired(String reason) {
    return new ContainerDRApplyResult(this, reason);
  }

  public boolean isFallbackRequired() {
    return !fallbackReason.isEmpty();
  }

  public String getFallbackReason() {
    return fallbackReason;
  }

  public long getDurableBlockCommitSequenceId() {
    return durableBlockCommitSequenceId;
  }

  public long getSourceBlockCommitSequenceId() {
    return sourceBlockCommitSequenceId;
  }

  public long getLatestSourcePutBlockTime() {
    return latestSourcePutBlockTime;
  }

  public long getOldestUnrecoveredPutBlockTime() {
    return oldestUnrecoveredPutBlockTime;
  }

  public long getBytesApplied() {
    return bytesApplied;
  }

  public long getBlocksApplied() {
    return blocksApplied;
  }

  public String getMessage() {
    return message;
  }
}
