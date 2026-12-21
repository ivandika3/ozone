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

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.hdds.utils.BackgroundService;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;

/**
 * Interface to handle bucket replication commands.
 */
public interface BucketReplicationManager {

  /**
   * List the bucket replication based on the volume name, bucket name, and prefix.
   * @param volumeName volume name.
   * @param bucketName bucket name.
   * @param prevKey  the start bucket replication key of the bucket replications,
   *                 only bucket replications whose name is after this value will be included
   *                 in the result. This key is excluded from the result.
   *                 The startKey will exclude the /{volumeName}/{bucketName}/ prefix.
   * @param prefix the prefix of the bucket replication key. The format of the prefix should be similar to
   *               startKey.
   * @param maxKeys the maximum number of bucket replications to return.
   * @return a list of bucket replications.
   * @throws IOException
   */
  List<OmBucketReplicationInfo> listBucketReplications(String volumeName, String bucketName, String prevKey,
      String prefix, int maxKeys) throws IOException;

  /**
   * Get bucket replication info using OmBucketReplicationArgs.
   * @param bucketReplicationArgs bucket replication args.
   * @return OmBucketReplicationInfo instance for the bucket replication info.
   * @throws IOException
   */
  default OmBucketReplicationInfo getBucketReplication(OmBucketReplicationArgs bucketReplicationArgs)
      throws IOException {
    return getBucketReplication(
        bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(),
        bucketReplicationArgs.getTargetBucketName());
  }

  /**
   * Get bucket replication info.
   * @param volumeName the source volume name, should not be the volume of linked bucket.
   * @param bucketName the source bucket name, should not be a linked bucket.
   * @param targetServiceId target service ID.
   * @param targetVolumeName target volume name.
   * @param targetBucketName target bucket name.
   * @return OmBucketReplicationInfo instance for the bucket replication info.
   * @throws IOException
   */
  OmBucketReplicationInfo getBucketReplication(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName) throws IOException;

  /**
   * List batch replication tasks for a bucket replication.
   * @param bucketReplicationId bucket replication ID.
   * @param commandStatus command status.
   * @param count number of commands returned.
   * @return a list of batch replication tasks.
   * @throws IOException
   */
  List<OmBatchReplicationTask> listBatchReplicationTasks(String bucketReplicationId,
      String commandStatus, int count) throws IOException;

  /**
   * List incremental replication tasks for a bucket replication.
   * @param bucketReplicationId bucket replication ID.
   * @param commandStatus command status.
   * @param count number of commands returned.
   * @return a list of incremental replication tasks.
   * @throws IOException
   */
  List<OmIncrementalReplicationTask> listIncrementalReplicationTasks(String bucketReplicationId,
      String commandStatus, int count) throws IOException;

  /**
   * Get bucket replication service.
   * @return bucket replication service.
   */
  BackgroundService getBucketReplicationService();

}
