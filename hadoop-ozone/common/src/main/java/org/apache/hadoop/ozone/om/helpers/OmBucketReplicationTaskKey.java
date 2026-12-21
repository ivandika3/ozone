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

import java.util.Objects;

/**
 * Bucket replication task DB key. See OmBucketReplicationTaskKeyCodec
 * for more information regarding the format.
 */
public final class OmBucketReplicationTaskKey {

  private final String bucketReplicationId;
  // TODO: Instead of using string, it might be better to use sequential num / enum so that RocksDB
  //  iterator seek will not be too long for some command status
  //  PENDING -> 1
  //  EXECUTING -> 2
  //  SUCCEEDED -> 3;
  //  FAILED -> 4
  private final String taskStatus;
  private final long taskId;

  public OmBucketReplicationTaskKey(String bucketReplicationId,
      String taskStatus, long taskId) {
    this.bucketReplicationId = bucketReplicationId;
    this.taskStatus = taskStatus;
    this.taskId = taskId;
  }

  public String getBucketReplicationId() {
    return bucketReplicationId;
  }

  public String getTaskStatus() {
    return taskStatus;
  }

  public long getTaskId() {
    return taskId;
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    OmBucketReplicationTaskKey that = (OmBucketReplicationTaskKey) o;
    return taskId == that.taskId && Objects.equals(bucketReplicationId, that.bucketReplicationId) &&
        Objects.equals(taskStatus, that.taskStatus);
  }

  @Override
  public int hashCode() {
    return Objects.hash(bucketReplicationId, taskStatus, taskId);
  }

  @Override
  public String toString() {
    return "OmBucketReplicationTaskKey{" +
        "bucketReplicationId='" + bucketReplicationId + '\'' +
        ", taskStatus='" + taskStatus + '\'' +
        ", taskId=" + taskId +
        '}';
  }
}
