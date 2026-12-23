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

import java.time.Duration;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.apache.hadoop.hdds.conf.ReconfigurableConfig;

/**
 * Datanode-side configuration for cross-DC DR replication streams.
 */
@ConfigGroup(prefix = "hdds.datanode.dr.replication")
public class ContainerDRReplicationConfig extends ReconfigurableConfig {
  public static final int DEFAULT_MAX_BATCH_RECORDS = 1000;
  public static final long DEFAULT_MAX_BATCH_BYTES = 128L * 1024 * 1024;
  public static final long DEFAULT_MAX_BATCH_SERIALIZED_BYTES =
      16L * 1024 * 1024;
  public static final long DEFAULT_MAX_BLOCK_RESPONSE_BYTES =
      16L * 1024 * 1024;
  public static final long MAX_GRPC_RESPONSE_BYTES = 64L * 1024 * 1024;
  public static final Duration DEFAULT_BLOCK_FETCH_ATTEMPT_TIMEOUT =
      Duration.ofSeconds(90);
  public static final Duration DEFAULT_BLOCK_FETCH_TIMEOUT =
      Duration.ofMinutes(5);

  @Config(key = "hdds.datanode.dr.replication.streams.limit",
      type = ConfigType.INT,
      defaultValue = "10",
      reconfigurable = true,
      tags = {ConfigTag.DATANODE},
      description = "Maximum number of active DR replication streams on a " +
          "datanode.")
  private volatile int maxStreams = 10;

  @Config(key = "hdds.datanode.dr.replication.queue.limit",
      type = ConfigType.INT,
      defaultValue = "1024",
      tags = {ConfigTag.DATANODE},
      description = "Maximum number of queued DR replication stream tasks on " +
          "a datanode.")
  private int queueLimit = 1024;

  @Config(key = "hdds.datanode.dr.replication.batch.max.bytes",
      type = ConfigType.SIZE,
      defaultValue = "128MB",
      tags = {ConfigTag.DATANODE},
      description = "Maximum committed block payload represented by one delta batch. " +
          "This is to prevent the subsequent block download from overloading the source datanode. " +
          "If a single delta contains a block larger than this maximum, it is still returned to ensure progress.")
  private long maxBatchBytes = DEFAULT_MAX_BATCH_BYTES;

  @Config(key = "hdds.datanode.dr.replication.batch.max.serialized.bytes",
      type = ConfigType.SIZE,
      defaultValue = "16MB",
      tags = {ConfigTag.DATANODE},
      description = "Maximum serialized protobuf response bytes to include in " +
          "one DR delta batch. The first delta record may exceed this limit so " +
          "replication can continue making progress.")
  private long maxBatchSerializedBytes = DEFAULT_MAX_BATCH_SERIALIZED_BYTES;

  @Config(key = "hdds.datanode.dr.replication.block.response.max.bytes",
      type = ConfigType.SIZE,
      defaultValue = "16MB",
      tags = {ConfigTag.DATANODE},
      description = "Maximum estimated bytes to include in one DR full block " +
          "fetch response batch. A single chunk may exceed this limit so " +
          "replication can continue making progress.")
  private long maxBlockResponseBytes = DEFAULT_MAX_BLOCK_RESPONSE_BYTES;

  @Config(key = "hdds.datanode.dr.replication.batch.max.records",
      type = ConfigType.INT,
      defaultValue = "1000",
      tags = {ConfigTag.DATANODE},
      description = "Maximum full block delta records to include in one DR " +
          "delta batch.")
  private int maxBatchRecords = DEFAULT_MAX_BATCH_RECORDS;

  @Config(key = "hdds.datanode.dr.replication.delta.fetch.timeout",
      type = ConfigType.TIME,
      defaultValue = "35s",
      reconfigurable = true,
      tags = {ConfigTag.DATANODE},
      description = "Maximum time a DR target waits for one source delta " +
          "batch RPC to complete.")
  private volatile Duration deltaFetchTimeout = Duration.ofSeconds(35);

  @Config(key = "hdds.datanode.dr.replication.block.fetch.attempt.timeout",
      type = ConfigType.TIME,
      defaultValue = "90s",
      tags = {ConfigTag.DATANODE},
      description = "Maximum transport time for one source to stream a full " +
          "block before another source is tried. Local filesystem calls that " +
          "have already entered the kernel are not forcibly interruptible.")
  private Duration blockFetchAttemptTimeout =
      DEFAULT_BLOCK_FETCH_ATTEMPT_TIMEOUT;

  @Config(key = "hdds.datanode.dr.replication.block.fetch.timeout",
      type = ConfigType.TIME,
      defaultValue = "5m",
      tags = {ConfigTag.DATANODE},
      description = "Maximum total time a DR target spends fetching one full " +
          "block across all assignment sources.")
  private Duration blockFetchTimeout = DEFAULT_BLOCK_FETCH_TIMEOUT;

  @Config(key = "hdds.datanode.dr.replication.cleanup.task.timeout",
      type = ConfigType.TIME,
      defaultValue = "30s",
      tags = {ConfigTag.DATANODE},
      description = "Maximum time stale target cleanup waits for the matching " +
          "DR replication task to stop before leaving the container for retry.")
  private Duration cleanupTaskTimeout = Duration.ofSeconds(30);

  @Config(key = "hdds.datanode.dr.replication.stale.command.retention",
      type = ConfigType.TIME,
      defaultValue = "24h",
      tags = {ConfigTag.DATANODE},
      description = "How long a datanode rejects delayed DR start and " +
          "promotion commands after their assignment epoch is invalidated.")
  private Duration staleCommandRetention = Duration.ofHours(24);

  @Config(key = "hdds.datanode.dr.replication.apply.parallelism",
      type = ConfigType.INT,
      defaultValue = "4",
      tags = {ConfigTag.DATANODE},
      description = "Maximum full block deltas applied concurrently for one " +
          "target DR container.")
  private int applyParallelism = 4;

  @Config(key = "hdds.datanode.dr.replication.validation.threads",
      type = ConfigType.INT,
      defaultValue = "1",
      tags = {ConfigTag.DATANODE},
      description = "Maximum concurrent DR target container validations.")
  private int validationThreads = 1;

  @Config(key = "hdds.datanode.dr.replication.validation.queue.limit",
      type = ConfigType.INT,
      defaultValue = "128",
      tags = {ConfigTag.DATANODE},
      description = "Maximum queued DR target container validations.")
  private int validationQueueLimit = 128;

  @Config(key = "hdds.datanode.dr.replication.validation.timeout",
      type = ConfigType.TIME,
      defaultValue = "10m",
      tags = {ConfigTag.DATANODE},
      description = "Maximum time for fetching one source container checksum.")
  private Duration validationTimeout = Duration.ofMinutes(10);

  @PostConstruct
  public void validate() {
    requirePositive(maxStreams, "streams.limit");
    requirePositive(queueLimit, "queue.limit");
    requirePositive(maxBatchBytes, "batch.max.bytes");
    requirePositive(maxBatchSerializedBytes, "batch.max.serialized.bytes");
    requirePositive(maxBlockResponseBytes, "block.response.max.bytes");
    requirePositive(maxBatchRecords, "batch.max.records");
    requirePositive(applyParallelism, "apply.parallelism");
    if (maxStreams > Integer.MAX_VALUE / applyParallelism) {
      throw new IllegalArgumentException("streams.limit and apply.parallelism " +
          "must not exceed the maximum integer value when multiplied");
    }
    if (cleanupTaskTimeout == null || cleanupTaskTimeout.isZero() ||
        cleanupTaskTimeout.isNegative()) {
      throw new IllegalArgumentException(
          "cleanup.task.timeout must be greater than zero");
    }
    requirePositive(deltaFetchTimeout, "delta.fetch.timeout");
    requirePositive(staleCommandRetention, "stale.command.retention");
    requirePositive(blockFetchAttemptTimeout,
        "block.fetch.attempt.timeout");
    requirePositive(blockFetchTimeout, "block.fetch.timeout");
    if (blockFetchTimeout.compareTo(blockFetchAttemptTimeout) < 0) {
      throw new IllegalArgumentException("block.fetch.timeout must be greater " +
          "than or equal to block.fetch.attempt.timeout");
    }
    if (maxBlockResponseBytes <= 0 ||
        maxBlockResponseBytes > MAX_GRPC_RESPONSE_BYTES) {
      throw new IllegalArgumentException("block.response.max.bytes must be " +
          "greater than zero and no greater than " +
          MAX_GRPC_RESPONSE_BYTES);
    }
    if (maxBatchSerializedBytes > MAX_GRPC_RESPONSE_BYTES) {
      throw new IllegalArgumentException("batch.max.serialized.bytes must be " +
          "no greater than " + MAX_GRPC_RESPONSE_BYTES);
    }
    requirePositive(validationThreads, "validation.threads");
    requirePositive(validationQueueLimit, "validation.queue.limit");
    requirePositive(validationTimeout, "validation.timeout");
  }

  private static void requirePositive(long value, String key) {
    if (value <= 0) {
      throw new IllegalArgumentException(key + " must be greater than zero");
    }
  }

  private static void requirePositive(Duration value, String key) {
    if (value == null || value.isZero() || value.isNegative()) {
      throw new IllegalArgumentException(key + " must be greater than zero");
    }
  }

  public int getMaxStreams() {
    return maxStreams;
  }

  public void setMaxStreams(int maxStreams) {
    this.maxStreams = maxStreams;
  }

  public int getQueueLimit() {
    return queueLimit;
  }

  public void setQueueLimit(int queueLimit) {
    this.queueLimit = queueLimit;
  }

  public long getMaxBatchBytes() {
    return maxBatchBytes;
  }

  public void setMaxBatchBytes(long maxBatchBytes) {
    this.maxBatchBytes = maxBatchBytes;
  }

  public long getMaxBatchSerializedBytes() {
    return maxBatchSerializedBytes;
  }

  public void setMaxBatchSerializedBytes(long maxBatchSerializedBytes) {
    this.maxBatchSerializedBytes = maxBatchSerializedBytes;
  }

  public long getMaxBlockResponseBytes() {
    return maxBlockResponseBytes;
  }

  public void setMaxBlockResponseBytes(long maxBlockResponseBytes) {
    this.maxBlockResponseBytes = maxBlockResponseBytes;
  }

  public int getMaxBatchRecords() {
    return maxBatchRecords;
  }

  public void setMaxBatchRecords(int maxBatchRecords) {
    this.maxBatchRecords = maxBatchRecords;
  }

  public Duration getDeltaFetchTimeout() {
    return deltaFetchTimeout;
  }

  public void setDeltaFetchTimeout(Duration deltaFetchTimeout) {
    this.deltaFetchTimeout = deltaFetchTimeout;
  }

  public Duration getBlockFetchAttemptTimeout() {
    return blockFetchAttemptTimeout;
  }

  public void setBlockFetchAttemptTimeout(Duration blockFetchAttemptTimeout) {
    this.blockFetchAttemptTimeout = blockFetchAttemptTimeout;
  }

  public Duration getBlockFetchTimeout() {
    return blockFetchTimeout;
  }

  public void setBlockFetchTimeout(Duration blockFetchTimeout) {
    this.blockFetchTimeout = blockFetchTimeout;
  }

  public Duration getCleanupTaskTimeout() {
    return cleanupTaskTimeout;
  }

  public void setCleanupTaskTimeout(Duration cleanupTaskTimeout) {
    this.cleanupTaskTimeout = cleanupTaskTimeout;
  }

  public Duration getStaleCommandRetention() {
    return staleCommandRetention;
  }

  public void setStaleCommandRetention(Duration staleCommandRetention) {
    this.staleCommandRetention = staleCommandRetention;
  }

  public int getApplyParallelism() {
    return applyParallelism;
  }

  public void setApplyParallelism(int applyParallelism) {
    this.applyParallelism = applyParallelism;
  }

  public int getValidationThreads() {
    return validationThreads;
  }

  public void setValidationThreads(int validationThreads) {
    this.validationThreads = validationThreads;
  }

  public int getValidationQueueLimit() {
    return validationQueueLimit;
  }

  public void setValidationQueueLimit(int validationQueueLimit) {
    this.validationQueueLimit = validationQueueLimit;
  }

  public Duration getValidationTimeout() {
    return validationTimeout;
  }

  public void setValidationTimeout(Duration validationTimeout) {
    this.validationTimeout = validationTimeout;
  }
}
