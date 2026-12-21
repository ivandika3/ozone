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

import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationStatusProto;

/**
 * Bucket replication status.
 */
public enum BucketReplicationStatus {
  STARTING,
  RUNNING,
  PAUSING,
  PAUSED,
  RESUMING,
  FAILING,
  FAILED,
  STOPPING,
  // Currently the difference between pausing and stopping are:
  // - pausing is intended to be short-term, whereas stopping should almost mean permanent stopping
  //   - For example, admin can pause bucket replication before source / target OM service restarts to
  //     prevent failures
  // - pausing will preserve the ReplicationStage so resuming it will continue where the ReplicationStage
  //   left off. stopping will basically restarts the whole replication process from the beginning. This
  //   means that we need to clean the target bucket to prepare for the initial batch replication validation

  // - pausing will simply suspend the jobworkers running the jobs, when it resumes the same jobworkers
  //   will continue the job. stopping will terminate all replication jobs in the jobworkers.
  // In the future, we will see whether stopping and pausing concepts can be merged
  // (since both are currently "resumable")

  STOPPED;

  public static BucketReplicationStatus fromProto(BucketReplicationStatusProto bucketReplicationStatus) {
    if (bucketReplicationStatus == null) {
      throw new IllegalArgumentException("Bucket replication status is null");
    }
    switch (bucketReplicationStatus) {
    case STARTING:
      return BucketReplicationStatus.STARTING;
    case RUNNING:
      return BucketReplicationStatus.RUNNING;
    case PAUSING:
      return BucketReplicationStatus.PAUSING;
    case PAUSED:
      return BucketReplicationStatus.PAUSED;
    case RESUMING:
      return BucketReplicationStatus.RESUMING;
    case STOPPING:
      return BucketReplicationStatus.STOPPING;
    case STOPPED:
      return BucketReplicationStatus.STOPPED;
    case FAILING:
      return BucketReplicationStatus.FAILING;
    case FAILED:
      return BucketReplicationStatus.FAILED;
    default:
      throw new IllegalArgumentException(
          "Unsupported bucket replication status " + bucketReplicationStatus);
    }
  }

  public BucketReplicationStatusProto toProto() {
    switch (this) {
    case STARTING:
      return BucketReplicationStatusProto.STARTING;
    case RUNNING:
      return BucketReplicationStatusProto.RUNNING;
    case PAUSING:
      return BucketReplicationStatusProto.PAUSING;
    case PAUSED:
      return BucketReplicationStatusProto.PAUSED;
    case RESUMING:
      return BucketReplicationStatusProto.RESUMING;
    case STOPPING:
      return BucketReplicationStatusProto.STOPPING;
    case STOPPED:
      return BucketReplicationStatusProto.STOPPED;
    case FAILING:
      return BucketReplicationStatusProto.FAILING;
    case FAILED:
      return BucketReplicationStatusProto.FAILED;
    default:
      throw new IllegalArgumentException(
          "Unsupported bucket replication status " + this);
    }
  }

  public boolean isStoppedOrFailed() {
    return this == STOPPED || this == FAILED;
  }
}
