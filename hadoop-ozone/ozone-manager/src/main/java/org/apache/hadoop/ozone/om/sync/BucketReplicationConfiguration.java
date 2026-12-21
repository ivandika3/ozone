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

  @Config(key = "ozone.bucket.replication.batch.max.retry.count",
      defaultValue = "3",
      description = "The maximum retry count for batch replication tasks before " +
          "the whole batch replication is marked as failed",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int batchReplicationMaxRetryCount = 3;

  @Config(key = "ozone.bucket.replication.incremental.max.retry.count",
      defaultValue = "3",
      description = "The maximum retry count for incremental replication tasks before " +
          "the whole incremental replication is marked as failed",
      type = ConfigType.INT,
      tags = {ConfigTag.OM, ConfigTag.JOBWORKER})
  private int incrementalReplicationMaxRetryCount = 3;

  public int getBatchReplicationMaxRetryCount() {
    return batchReplicationMaxRetryCount;
  }

  public BucketReplicationConfiguration setBatchReplicationMaxRetryCount(int maxRetryCount) {
    this.batchReplicationMaxRetryCount = maxRetryCount;
    return this;
  }

  public int getIncrementalReplicationMaxRetryCount() {
    return incrementalReplicationMaxRetryCount;
  }

  public BucketReplicationConfiguration setIncrementalReplicationMaxRetryCount(int maxRetryCount) {
    this.incrementalReplicationMaxRetryCount = maxRetryCount;
    return this;
  }

  @PostConstruct
  public void validate() {
    Preconditions.checkState(batchReplicationMaxRetryCount >= 0);
    Preconditions.checkState(incrementalReplicationMaxRetryCount > 0);
  }
}
