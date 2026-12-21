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

package org.apache.hadoop.ozone.om.sync;

import static org.apache.hadoop.ozone.OzoneConsts.GB;
import static org.apache.hadoop.ozone.om.sync.BucketReplicationConfiguration.CONFIG_PREFIX;

import com.google.common.base.Preconditions;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;

/**
 * Bucket replication configurations.
 */
@ConfigGroup(prefix = CONFIG_PREFIX)
public class BucketReplicationConfiguration {
  static final String CONFIG_PREFIX = "ozone.bucket.replication";

  @Config(key = "ozone.bucket.replication.batch.interval.ms",
      defaultValue = "30s",
      description = "The interval of batch replication of " +
          "processing the pending replication tasks and sending commands " +
          "to the jobworkers",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long batchReplicationIntervalMs = 30_000;

  // TODO(BR): Do some size calculation of the DB overhead for bucket with a certain size vs # of entries
  @Config(key = "ozone.bucket.replication.batch.split.max.size",
      defaultValue = "5GB",
      description = "The maximum size of a single batch replication split that will " +
          "be sent to the jobworker for replication. This is used to reduce the overhead " +
          "of each jobworker and reducing the batch replication duration. " +
          "If the source bucket snapshot size is smaller than this or if the number of " +
          "entries in the split already exceeded ozone.bucket.replication.batch.split.max.entries, " +
          "the batch split size can be smaller than this value.",
      type = ConfigType.SIZE,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long batchReplicationSplitMaxSize = 5 * GB;

  @Config(key = "ozone.bucket.replication.batch.split.max.entries",
      defaultValue = "1000",
      description = "The maximum keys in a single batch replication split that will " +
          "be sent to the jobworker for replication. This is used to reduce the overhead " +
          "of each jobworker and reducing the batch replication duration. " +
          "If the source bucket snapshot entries is smaller than this or if the " +
          "size in the split already exceeded ozone.bucket.replication.batch.split.max.size, " +
          "the batch split entries can be smaller than this value.",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int batchReplicationSplitMaxEntries = 1000;

  @Config(key = "ozone.bucket.replication.batch.list.cache.size",
      defaultValue = "1000",
      description = "The number of source snapshot keys to list in a single batch " +
          "while splitting the initial batch replication into tasks",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int batchReplicationListCacheSize = 1000;

  @Config(key = "ozone.bucket.replication.batch.max.retry.count",
      defaultValue = "3",
      description = "The maximum retry count for batch replication tasks before " +
          "the whole batch replication is marked as failed",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int batchReplicationMaxRetryCount = 3;

  @Config(key = "ozone.bucket.replication.batch.task.expire.ms",
      defaultValue = "300s",
      description = "The maximum time that the particular task has not been updated by jobworker " +
          "command status before marking the task as expired and retrying the task",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long batchReplicationTaskExpireMs = 300_000;

  @Config(key = "ozone.bucket.replication.batch.max.executing.tasks.count",
      defaultValue = "10",
      description = "Maximum number of executing replication commands that can exist for a " +
          "bucket replication. When this limit is reached, new command sending will " +
          "be blocked until some executing commands complete.",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int batchReplicationMaxExecutingTasksCount = 10;

  @Config(key = "ozone.bucket.replication.incremental.interval.ms",
      defaultValue = "30s",
      description = "The interval of incremental replication of " +
          "processing the pending replication tasks and sending commands " +
          "to the jobworkers",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long incrementalReplicationIntervalMs = 30_000;

  @Config(key = "ozone.bucket.replication.incremental.next.delay.ms",
      defaultValue = "5m",
      description = "The amount of time to wait before the next incremental replication.",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long incrementalReplicationNextDelayMs = 300_000;

  @Config(key = "ozone.bucket.replication.incremental.snapdiff.page.size",
      defaultValue = "1000",
      description = "The maximum number of entries for a single snapdiff list. " +
          "Currently this is also used as the split size to send for a single " +
          "jobworker. This value will be capped at ozone.om.snapshot.diff.max.page.size",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int incrementalReplicationSnapdiffPageSize = 1000;

  @Config(key = "ozone.bucket.replication.incremental.snapdiff.check.interval.ms",
      defaultValue = "1m",
      description = "The interval of checking whether the snapdiff has been completed " +
          "in the source OM",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long incrementalReplicationSnapdiffCheckIntervalMs = 60_000;

  // TODO(BR): Unlike snapshot creation, the duration of snapdiff is proportional to the
  //  number of keys in between the snapshots, so we might not be able to set a universal
  //  timeout.
  @Config(key = "ozone.bucket.replication.incremental.snapdiff.check.timeout.ms",
      defaultValue = "15m",
      description = "The wait time of checking whether the snapdiff has been completed " +
          "in the source OM. If the wait time has elapsed, the replication " +
          "is considered failed.",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long incrementalReplicationSnapdiffCheckTimeoutMs = 900_000;

  @Config(key = "ozone.bucket.replication.incremental.snapshot.list.cache.size",
      defaultValue = "1000",
      description = "The number of snapshots to cache while listing the snapshots",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int incrementalReplicationSnapshotListCacheSize = 1000;

  @Config(key = "ozone.bucket.replication.incremental.max.retry.count",
      defaultValue = "3",
      description = "The maximum retry count for incremental replication tasks before " +
          "the whole incremental replication is marked as failed",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int incrementalReplicationMaxRetryCount = 3;

  @Config(key = "ozone.bucket.replication.incremental.task.expire.ms",
      defaultValue = "300s",
      description = "The maximum time that the particular task has not been updated by " +
          "jobworker command status before marking the task as expired and " +
          "retrying the task",
      type = ConfigType.TIME,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private long incrementalReplicationTaskExpireMs = 300_000;

  @Config(key = "ozone.bucket.replication.incremental.max.executing.tasks.count",
      defaultValue = "10",
      description = "Maximum number of executing replication commands that can exist " +
          "for a bucket replication. When this limit is reached, new command " +
          "sending will be blocked until some executing commands complete.",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int incrementalReplicationMaxExecutingTasksCount = 10;

  public long getBatchReplicationIntervalMs() {
    return batchReplicationIntervalMs;
  }

  public BucketReplicationConfiguration setBatchReplicationIntervalMs(long batchReplicationIntervalMs) {
    this.batchReplicationIntervalMs = batchReplicationIntervalMs;
    return this;
  }

  public long getBatchReplicationSplitMaxSize() {
    return batchReplicationSplitMaxSize;
  }

  public BucketReplicationConfiguration setBatchReplicationSplitMaxSize(long batchReplicationSplitMaxSize) {
    this.batchReplicationSplitMaxSize = batchReplicationSplitMaxSize;
    return this;
  }

  public int getBatchReplicationSplitMaxEntries() {
    return batchReplicationSplitMaxEntries;
  }

  public BucketReplicationConfiguration setBatchReplicationSplitMaxEntries(int batchReplicationSplitMaxEntries) {
    this.batchReplicationSplitMaxEntries = batchReplicationSplitMaxEntries;
    return this;
  }

  public int getBatchReplicationSnapshotListCacheSize() {
    return batchReplicationListCacheSize;
  }

  public BucketReplicationConfiguration setBatchReplicationListCacheSize(int batchReplicationListCacheSize) {
    this.batchReplicationListCacheSize = batchReplicationListCacheSize;
    return this;
  }

  public int getBatchReplicationMaxRetryCount() {
    return batchReplicationMaxRetryCount;
  }

  public BucketReplicationConfiguration setBatchReplicationMaxRetryCount(int maxRetryCount) {
    this.batchReplicationMaxRetryCount = maxRetryCount;
    return this;
  }

  public long getBatchReplicationTaskExpireMs() {
    return batchReplicationTaskExpireMs;
  }

  public void setBatchReplicationTaskExpireMs(long batchReplicationTaskExpireMs) {
    this.batchReplicationTaskExpireMs = batchReplicationTaskExpireMs;
  }

  public int getBatchReplicationMaxExecutingTasksCount() {
    return batchReplicationMaxExecutingTasksCount;
  }

  public void setBatchReplicationMaxExecutingTasksCount(int batchReplicationMaxExecutingTasksCount) {
    this.batchReplicationMaxExecutingTasksCount = batchReplicationMaxExecutingTasksCount;
  }

  public long getIncrementalReplicationIntervalMs() {
    return incrementalReplicationIntervalMs;
  }

  public BucketReplicationConfiguration setIncrementalReplicationIntervalMs(long intervalMs) {
    this.incrementalReplicationIntervalMs = intervalMs;
    return this;
  }

  public long getIncrementalReplicationNextDelayMs() {
    return incrementalReplicationNextDelayMs;
  }

  public BucketReplicationConfiguration setIncrementalReplicationNextDelayMs(long delayMs) {
    this.incrementalReplicationNextDelayMs = delayMs;
    return this;
  }

  public int getIncrementalReplicationSnapdiffPageSize() {
    return incrementalReplicationSnapdiffPageSize;
  }

  public BucketReplicationConfiguration setIncrementalReplicationSnapdiffPageSize(
      int incrementalReplicationSnapdiffPageSize) {
    this.incrementalReplicationSnapdiffPageSize = incrementalReplicationSnapdiffPageSize;
    return this;
  }

  public long getIncrementalReplicationSnapdiffCheckIntervalMs() {
    return incrementalReplicationSnapdiffCheckIntervalMs;
  }

  public BucketReplicationConfiguration setIncrementalReplicationSnapdiffCheckIntervalMs(long intervalMs) {
    this.incrementalReplicationSnapdiffCheckIntervalMs = intervalMs;
    return this;
  }

  public long getIncrementalReplicationSnapdiffCheckTimeoutMs() {
    return incrementalReplicationSnapdiffCheckTimeoutMs;
  }

  public BucketReplicationConfiguration setIncrementalReplicationSnapdiffCheckTimeoutMs(long timeoutMs) {
    this.incrementalReplicationSnapdiffCheckTimeoutMs = timeoutMs;
    return this;
  }

  public int getIncrementalReplicationSnapshotListCacheSize() {
    return incrementalReplicationSnapshotListCacheSize;
  }

  public BucketReplicationConfiguration setIncrementalReplicationSnapshotListCacheSize(
      int incrementalReplicationSnapshotListCacheSize) {
    this.incrementalReplicationSnapshotListCacheSize = incrementalReplicationSnapshotListCacheSize;
    return this;
  }

  public int getIncrementalReplicationMaxRetryCount() {
    return incrementalReplicationMaxRetryCount;
  }

  public BucketReplicationConfiguration setIncrementalReplicationMaxRetryCount(int maxRetryCount) {
    this.incrementalReplicationMaxRetryCount = maxRetryCount;
    return this;
  }

  public long getIncrementalReplicationTaskExpireMs() {
    return incrementalReplicationTaskExpireMs;
  }

  public void setIncrementalReplicationTaskExpireMs(long incrementalReplicationTaskExpireMs) {
    this.incrementalReplicationTaskExpireMs = incrementalReplicationTaskExpireMs;
  }

  public int getIncrementalReplicationMaxExecutingTasksCount() {
    return incrementalReplicationMaxExecutingTasksCount;
  }

  public void setIncrementalReplicationMaxExecutingTasksCount(int incrementalReplicationMaxExecutingTasksCount) {
    this.incrementalReplicationMaxExecutingTasksCount = incrementalReplicationMaxExecutingTasksCount;
  }

  @PostConstruct
  public void validate() {
    Preconditions.checkState(batchReplicationIntervalMs >= 0);
    Preconditions.checkState(batchReplicationSplitMaxSize > 0);
    Preconditions.checkState(batchReplicationSplitMaxEntries > 0);
    Preconditions.checkState(batchReplicationListCacheSize > 0);
    Preconditions.checkState(batchReplicationMaxRetryCount >= 0);
    Preconditions.checkState(batchReplicationTaskExpireMs > 0);
    Preconditions.checkState(batchReplicationMaxExecutingTasksCount > 0);

    Preconditions.checkState(incrementalReplicationIntervalMs >= 0);
    Preconditions.checkState(incrementalReplicationSnapdiffPageSize > 0);
    Preconditions.checkState(incrementalReplicationSnapshotListCacheSize > 0);
    Preconditions.checkState(incrementalReplicationMaxRetryCount > 0);
    Preconditions.checkState(incrementalReplicationTaskExpireMs > 0);
    Preconditions.checkState(incrementalReplicationMaxExecutingTasksCount > 0);
    Preconditions.checkState(
        incrementalReplicationSnapdiffCheckIntervalMs <= incrementalReplicationSnapdiffCheckTimeoutMs);
  }
}
