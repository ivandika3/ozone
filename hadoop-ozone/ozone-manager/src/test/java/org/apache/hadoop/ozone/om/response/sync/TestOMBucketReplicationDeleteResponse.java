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

import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.file.Path;
import java.util.UUID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateBucketReplicationResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteBucketReplicationResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link OMBucketReplicationDeleteResponse}.
 */
public class TestOMBucketReplicationDeleteResponse {

  @TempDir
  private Path folder;

  private OMMetadataManager omMetadataManager;
  private BatchOperation batchOperation;

  @BeforeEach
  public void setup() throws Exception {
    OzoneConfiguration ozoneConfiguration = new OzoneConfiguration();
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.toAbsolutePath().toString());
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, null);
    batchOperation = omMetadataManager.getStore().initBatchOperation();
  }

  @AfterEach
  public void tearDown() {
    if (batchOperation != null) {
      batchOperation.close();
    }
  }

  @Test
  public void testAddToDBBatch() throws Exception {
    String volumeName = "sourceVolume";
    String bucketName = "sourceBucket";
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "targetVolumeName";
    String targetBucketName = "targetBucketName";

    OmBucketReplicationInfo omBucketReplicationInfo =
        OmBucketReplicationInfo.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setVolumeName(volumeName)
            .setBucketName(bucketName)
            .setTargetServiceId(targetServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStatus(
                BucketReplicationStatus.FAILED)
            .setBucketReplicationStage(
                BucketReplicationStage.BATCH_REPLICATION)
            .setCreationTime(Time.now())
            .setModificationTime(Time.now())
            .setObjectID(0)
            .setUpdateID(0)
            .build();

    String bucketReplicationKey =
        omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
            targetServiceId, targetVolumeName, targetBucketName);

    OMBucketReplicationCreateResponse omBucketReplicationCreateResponse =
        new OMBucketReplicationCreateResponse(
            OMResponse.newBuilder()
                .setCmdType(OzoneManagerProtocolProtos.Type.CreateBucketReplication)
                .setStatus(OzoneManagerProtocolProtos.Status.OK)
                .setCreateBucketReplicationResponse(
                    CreateBucketReplicationResponse.newBuilder().build()).build(),
            omBucketReplicationInfo);

    OMBucketReplicationDeleteResponse omBucketReplicationDeleteResponse =
        new OMBucketReplicationDeleteResponse(
            OMResponse.newBuilder()
                .setCmdType(OzoneManagerProtocolProtos.Type.DeleteBucketReplication)
                .setStatus(OzoneManagerProtocolProtos.Status.OK)
                .setDeleteBucketReplicationResponse(
                    DeleteBucketReplicationResponse.newBuilder().build())
                .build(),
            bucketReplicationKey
        );

    omBucketReplicationCreateResponse.addToDBBatch(omMetadataManager, batchOperation);
    omBucketReplicationDeleteResponse.addToDBBatch(omMetadataManager, batchOperation);

    // Do manual commit and see whether addToBatch is successful or not.
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertNull(omMetadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey));
  }
}
