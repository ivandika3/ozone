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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.nio.file.Path;
import java.util.UUID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmInitialBatchReplicationInstance;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStageResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link OMBucketReplicationSetStageResponse}.
 */
public class TestOMBucketReplicationSetStageResponse {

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

    OmInitialBatchReplicationInstance omInitialBatchReplicationInstance =
        OmInitialBatchReplicationInstance.newBuilder()
            .setSnapshotName("source-snapshot")
            .setStartTime(Time.now())
            .setEndTime(Time.now())
            .build();

    OmBucketReplicationInfo initialBucketReplicationInfo =
        OmBucketReplicationInfo.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setVolumeName(volumeName)
            .setBucketName(bucketName)
            .setTargetServiceId(targetServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
            .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
            .setInitialBatchReplicationInstance(omInitialBatchReplicationInstance)
            .setCreationTime(Time.now())
            .setModificationTime(Time.now())
            .setObjectID(0)
            .setUpdateID(0)
            .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);
    omMetadataManager.getBucketReplicationInfoTable().put(bucketReplicationKey, initialBucketReplicationInfo);

    assertNotNull(omMetadataManager.getBucketReplicationInfoTable().getSkipCache(bucketReplicationKey));

    OmBucketReplicationInfo omBucketReplicationInfo =
        initialBucketReplicationInfo.toBuilder()
            .setBucketReplicationStage(BucketReplicationStage.INCREMENTAL_REPLICATION)
            .setModificationTime(Time.now())
            .build();

    OMBucketReplicationSetStageResponse omBucketReplicationSetStageResponse =
        new OMBucketReplicationSetStageResponse(
            OMResponse.newBuilder()
                .setCmdType(Type.SetBucketReplicationStage)
                .setStatus(OzoneManagerProtocolProtos.Status.OK)
                .setSetBucketReplicationStageResponse(
                    SetBucketReplicationStageResponse.newBuilder().build()).build(),
            omBucketReplicationInfo);

    omBucketReplicationSetStageResponse.addToDBBatch(omMetadataManager, batchOperation);

    // Do manual commit and see whether addToBatch is successful or not.
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    assertEquals(1, omMetadataManager.countRowsInTable(omMetadataManager.getBucketReplicationInfoTable()));

    try (Table.KeyValueIterator<String, OmBucketReplicationInfo> iterator =
        omMetadataManager.getBucketReplicationInfoTable().iterator()) {
      Table.KeyValue<String, OmBucketReplicationInfo> keyValue = iterator.next();
      assertEquals(bucketReplicationKey, keyValue.getKey());
      assertEquals(omBucketReplicationInfo, keyValue.getValue());
      assertEquals(BucketReplicationStage.INCREMENTAL_REPLICATION, keyValue.getValue().getBucketReplicationStage());
    }
  }
}
