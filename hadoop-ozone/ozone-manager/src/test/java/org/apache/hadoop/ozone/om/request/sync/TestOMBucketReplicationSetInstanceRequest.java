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

package org.apache.hadoop.ozone.om.request.sync;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationInstance;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.IncrementalReplicationInstance;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.InitialBatchReplicationInstance;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationInstanceRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link OMBucketReplicationSetInstanceRequest}.
 */
public class TestOMBucketReplicationSetInstanceRequest extends TestBucketReplicationRequest {

  @Test
  void testPreExecute() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    InitialBatchReplicationInstance initialBatchReplicationInstance = InitialBatchReplicationInstance.newBuilder()
        .setSnapshotName("source-snapshot")
        .build();

    doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
        BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationInstance, null);
  }

  @Test
  void testPreExecuteWithMismatchStageInstance() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    InitialBatchReplicationInstance initialBatchReplicationInstance = InitialBatchReplicationInstance.newBuilder()
        .setSnapshotName("source-snapshot")
        .build();
    OMException omException = assertThrows(OMException.class, () -> doPreExecute(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName, BucketReplicationStage.INCREMENTAL_REPLICATION,
        initialBatchReplicationInstance, null));
    assertEquals(ResultCodes.INVALID_REQUEST, omException.getResult());

    IncrementalReplicationInstance incrementalReplicationInstance = IncrementalReplicationInstance.newBuilder()
        .setFromSnapshot("from-snapshot")
        .setToSnapshot("to-snapshot")
        .build();
    omException = assertThrows(OMException.class, () -> doPreExecute(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName, BucketReplicationStage.BATCH_REPLICATION,
        null, incrementalReplicationInstance));
    assertEquals(ResultCodes.INVALID_REQUEST, omException.getResult());
  }

  @Test
  void testPreExecuteUnsupportedInstance() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OMException omException = assertThrows(OMException.class, () -> doPreExecute(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName, BucketReplicationStage.LIVE_REPLICATION,
        null, null));
    assertEquals(ResultCodes.INVALID_REQUEST, omException.getResult());
  }

  @Test
  void testValidateAndUpdateCacheSuccess() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OmBucketReplicationInfo bucketReplicationInfo = addBucketReplicationToCache(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName, BucketReplicationStage.BATCH_REPLICATION, null);
    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);

    InitialBatchReplicationInstance initialBatchReplicationInstance = InitialBatchReplicationInstance.newBuilder()
        .setSnapshotName("source-snapshot")
        .setStartTime(Time.now())
        .build();

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationInstance, null);
    OMBucketReplicationSetInstanceRequest omBucketReplicationSetInstanceRequest =
        new OMBucketReplicationSetInstanceRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetInstanceRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationInstanceResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationInstance, omResponse.getCmdType());

    OmBucketReplicationInfo updatedBucketReplicationInfo =
        omMetadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertEquals(bucketReplicationInfo.getId(), updatedBucketReplicationInfo.getId());
    assertEquals(bucketReplicationInfo.getVolumeName(), updatedBucketReplicationInfo.getVolumeName());
    assertEquals(bucketReplicationInfo.getBucketName(), updatedBucketReplicationInfo.getBucketName());
    assertEquals(bucketReplicationInfo.getTargetServiceId(), updatedBucketReplicationInfo.getTargetServiceId());
    assertEquals(bucketReplicationInfo.getTargetVolumeName(), updatedBucketReplicationInfo.getTargetVolumeName());
    assertEquals(bucketReplicationInfo.getTargetBucketName(), updatedBucketReplicationInfo.getTargetBucketName());
    assertEquals(bucketReplicationInfo.getBucketReplicationStatus(),
        updatedBucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(bucketReplicationInfo.getBucketReplicationStage(),
        updatedBucketReplicationInfo.getBucketReplicationStage());
    assertEquals(bucketReplicationInfo.getCreationTime(), updatedBucketReplicationInfo.getCreationTime());
    assertEquals(bucketReplicationInfo.getObjectID(), updatedBucketReplicationInfo.getObjectID());
    assertNotEquals(bucketReplicationInfo.getUpdateID(), updatedBucketReplicationInfo.getUpdateID());
    assertEquals(modifiedRequest.getSetBucketReplicationInstanceRequest().getModificationTime(),
        updatedBucketReplicationInfo.getModificationTime());
    assertNotNull(updatedBucketReplicationInfo.getInitialBatchReplicationInstance());
    assertEquals(initialBatchReplicationInstance,
        updatedBucketReplicationInfo.getInitialBatchReplicationInstance().getProtobuf());
    assertNull(updatedBucketReplicationInfo.getIncrementalReplicationInstance());
    assertNull(updatedBucketReplicationInfo.getLiveReplicationInstance());
  }

  @Test
  void testValidateAndUpdateCacheRemoveInstanceSuccess() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OmIncrementalReplicationInstance incrementalReplicationInstance = OmIncrementalReplicationInstance.newBuilder()
        .setFromSnapshot("from-snapshot")
        .setToSnapshot("to-snapshot")
        .setStartTime(Time.now())
        .build();
    OmBucketReplicationInfo bucketReplicationInfo = addBucketReplicationToCache(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName, BucketReplicationStage.INCREMENTAL_REPLICATION,
        incrementalReplicationInstance);
    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStage.INCREMENTAL_REPLICATION, null, null);
    OMBucketReplicationSetInstanceRequest omBucketReplicationSetInstanceRequest =
        new OMBucketReplicationSetInstanceRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetInstanceRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationInstanceResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationInstance, omResponse.getCmdType());

    OmBucketReplicationInfo updatedBucketReplicationInfo =
        omMetadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertEquals(bucketReplicationInfo.getId(), updatedBucketReplicationInfo.getId());
    assertEquals(bucketReplicationInfo.getBucketReplicationStatus(),
        updatedBucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(bucketReplicationInfo.getBucketReplicationStage(),
        updatedBucketReplicationInfo.getBucketReplicationStage());
    assertEquals(bucketReplicationInfo.getCreationTime(), updatedBucketReplicationInfo.getCreationTime());
    assertEquals(bucketReplicationInfo.getObjectID(), updatedBucketReplicationInfo.getObjectID());
    assertNotEquals(bucketReplicationInfo.getUpdateID(), updatedBucketReplicationInfo.getUpdateID());
    assertEquals(modifiedRequest.getSetBucketReplicationInstanceRequest().getModificationTime(),
        updatedBucketReplicationInfo.getModificationTime());
    assertNull(updatedBucketReplicationInfo.getInitialBatchReplicationInstance());
    assertNotNull(bucketReplicationInfo.getIncrementalReplicationInstance());
    assertNull(updatedBucketReplicationInfo.getIncrementalReplicationInstance());
    assertNull(updatedBucketReplicationInfo.getLiveReplicationInstance());
  }

  @Test
  void testValidateAndUpdateCacheBucketReplicationNotExist() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    InitialBatchReplicationInstance initialBatchReplicationInstance = InitialBatchReplicationInstance.newBuilder()
        .setSnapshotName("source-snapshot")
        .build();

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationInstance, null);
    OMBucketReplicationSetInstanceRequest omBucketReplicationSetInstanceRequest =
        new OMBucketReplicationSetInstanceRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetInstanceRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationInstanceResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_NOT_FOUND, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationInstance, omResponse.getCmdType());
  }

  @Test
  void testValidateAndUpdateCacheReplicationStageMismatch() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    addBucketReplicationToCache(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
        BucketReplicationStage.BATCH_REPLICATION, null);

    IncrementalReplicationInstance incrementalReplicationInstance = IncrementalReplicationInstance.newBuilder()
        .setFromSnapshot("from-snapshot")
        .setToSnapshot("to-snapshot")
        .build();

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStage.INCREMENTAL_REPLICATION, null, incrementalReplicationInstance);
    OMBucketReplicationSetInstanceRequest omBucketReplicationSetInstanceRequest =
        new OMBucketReplicationSetInstanceRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetInstanceRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationInstanceResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_STAGE_MISMATCH, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationInstance, omResponse.getCmdType());
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private OmBucketReplicationInfo addBucketReplicationToCache(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStage bucketReplicationStage,
      OmIncrementalReplicationInstance incrementalReplicationInstance) {
    long creationTime = Time.now();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .setBucketReplicationStatus(BucketReplicationStatus.STARTING)
        .setBucketReplicationStage(bucketReplicationStage)
        .setIncrementalReplicationInstance(incrementalReplicationInstance)
        .setCreationTime(creationTime)
        .setModificationTime(creationTime)
        .setObjectID(1L)
        .setUpdateID(1L)
        .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);
    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));
    return bucketReplicationInfo;
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private OMRequest doPreExecute(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStage bucketReplicationStage,
      InitialBatchReplicationInstance initialBatchReplicationInstance,
      IncrementalReplicationInstance incrementalReplicationInstance) throws Exception {

    OMRequest originalRequest = createSetBucketReplicationInstanceRequest(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName, bucketReplicationStage, initialBatchReplicationInstance,
        incrementalReplicationInstance);

    OMBucketReplicationSetInstanceRequest omBucketReplicationSetInstanceRequest =
        new OMBucketReplicationSetInstanceRequest(originalRequest);

    OMRequest modifiedRequest = omBucketReplicationSetInstanceRequest.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private OMRequest createSetBucketReplicationInstanceRequest(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStage bucketReplicationStage,
      InitialBatchReplicationInstance initialBatchReplicationInstance,
      IncrementalReplicationInstance incrementalReplicationInstance) {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName).build();

    SetBucketReplicationInstanceRequest.Builder requestBuilder =
        SetBucketReplicationInstanceRequest.newBuilder()
            .setBucketReplicationArgs(bucketReplicationArgs)
            .setReplicationStage(bucketReplicationStage.toProto());

    if (initialBatchReplicationInstance != null) {
      requestBuilder.setInitialBatchReplicationInstance(initialBatchReplicationInstance);
    }

    if (incrementalReplicationInstance != null) {
      requestBuilder.setIncrementalReplicationInstance(incrementalReplicationInstance);
    }

    return OMRequest.newBuilder().setSetBucketReplicationInstanceRequest(requestBuilder.build())
        .setCmdType(OzoneManagerProtocolProtos.Type.SetBucketReplicationInstance)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {
    SetBucketReplicationInstanceRequest originalSetBucketReplicationInstanceRequest =
        originalRequest.getSetBucketReplicationInstanceRequest();
    SetBucketReplicationInstanceRequest updatedSetBucketReplicationInstanceRequest =
        modifiedRequest.getSetBucketReplicationInstanceRequest();

    BucketReplicationArgs originalBucketArgs = originalSetBucketReplicationInstanceRequest.getBucketReplicationArgs();
    BucketReplicationArgs updatedBucketArgs = updatedSetBucketReplicationInstanceRequest.getBucketReplicationArgs();

    assertEquals(originalBucketArgs.getVolumeName(), updatedBucketArgs.getVolumeName());
    assertEquals(originalBucketArgs.getBucketName(), updatedBucketArgs.getBucketName());
    assertEquals(originalBucketArgs.getTargetServiceId(), updatedBucketArgs.getTargetServiceId());
    assertEquals(originalBucketArgs.getTargetVolumeName(), updatedBucketArgs.getTargetVolumeName());
    assertEquals(originalBucketArgs.getTargetBucketName(), updatedBucketArgs.getTargetBucketName());

    assertEquals(originalSetBucketReplicationInstanceRequest.getReplicationStage(),
        updatedSetBucketReplicationInstanceRequest.getReplicationStage());
    assertEquals(originalSetBucketReplicationInstanceRequest.getInitialBatchReplicationInstance(),
        updatedSetBucketReplicationInstanceRequest.getInitialBatchReplicationInstance());
    assertEquals(originalSetBucketReplicationInstanceRequest.getIncrementalReplicationInstance(),
        updatedSetBucketReplicationInstanceRequest.getIncrementalReplicationInstance());
    assertEquals(originalSetBucketReplicationInstanceRequest.getLiveReplicationInstance(),
        updatedSetBucketReplicationInstanceRequest.getLiveReplicationInstance());
    assertTrue(updatedSetBucketReplicationInstanceRequest.hasModificationTime());
  }
}
