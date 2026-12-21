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

package org.apache.hadoop.ozone.om.response.sync;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;

/**
 * Response for bucket replication set instance request.
 */
public class OMBucketReplicationSetInstanceResponse extends OMClientResponse {

  private final OmBucketReplicationInfo omBucketReplicationInfo;

  public OMBucketReplicationSetInstanceResponse(@Nonnull OMResponse omResponse,
      @Nonnull OmBucketReplicationInfo omBucketReplicationInfo) {
    super(omResponse);
    this.omBucketReplicationInfo = omBucketReplicationInfo;
  }

  /**
   * For when the request is not successful.
   * For a successful request, the other constructor should be used.
   */
  public OMBucketReplicationSetInstanceResponse(@Nonnull OMResponse omResponse) {
    super(omResponse);
    checkStatusNotOK();
    this.omBucketReplicationInfo = null;
  }

  @Override
  protected void addToDBBatch(OMMetadataManager omMetadataManager, BatchOperation batchOperation) throws IOException {
    String bucketReplicationKey =
        omMetadataManager.getBucketReplicationKey(
            omBucketReplicationInfo.getVolumeName(),
            omBucketReplicationInfo.getBucketName(),
            omBucketReplicationInfo.getTargetServiceId(),
            omBucketReplicationInfo.getTargetVolumeName(),
            omBucketReplicationInfo.getTargetBucketName());
    omMetadataManager.getBucketReplicationInfoTable().putWithBatch(batchOperation,
        bucketReplicationKey, omBucketReplicationInfo);
  }
}
