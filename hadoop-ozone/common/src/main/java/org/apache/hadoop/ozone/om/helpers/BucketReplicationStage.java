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

package org.apache.hadoop.ozone.om.helpers;

import org.apache.hadoop.hdds.protocol.proto.HddsProtos;

/**
 * Bucket replication stage.
 */
public enum BucketReplicationStage {
  // Initial bucket batch replication using Ozone snapshot
  BATCH_REPLICATION(1),
  // Incremental bucket replication using Ozone snapshot and snapdiffs
  INCREMENTAL_REPLICATION(2),
  // Near real-time replication
  LIVE_REPLICATION(3);

  private final int value;

  BucketReplicationStage(int value) {
    this.value = value;
  }

  public int getValue() {
    return value;
  }

  public static BucketReplicationStage fromProto(HddsProtos.BucketReplicationStageProto bucketReplicationStage) {
    if (bucketReplicationStage == null) {
      throw new IllegalArgumentException("Bucket replication stage is null");
    }
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      return BucketReplicationStage.BATCH_REPLICATION;
    case INCREMENTAL_REPLICATION:
      return BucketReplicationStage.INCREMENTAL_REPLICATION;
    case LIVE_REPLICATION:
      return BucketReplicationStage.LIVE_REPLICATION;
    default:
      throw new IllegalArgumentException("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  public HddsProtos.BucketReplicationStageProto toProto() {
    switch (this) {
    case BATCH_REPLICATION:
      return HddsProtos.BucketReplicationStageProto.BATCH_REPLICATION;
    case INCREMENTAL_REPLICATION:
      return HddsProtos.BucketReplicationStageProto.INCREMENTAL_REPLICATION;
    case LIVE_REPLICATION:
      return HddsProtos.BucketReplicationStageProto.LIVE_REPLICATION;
    default:
      throw new IllegalArgumentException("Unsupported bucket replication stage "
          + this);
    }
  }
}
