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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.BucketReplicationStageProto;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStageRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link OMBucketReplicationSetStageRequest}.
 */
public class TestOMBucketReplicationSetStageRequest extends TestBucketReplicationRequest {

  @Test
  void testPreExecute() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
        BucketReplicationStageProto.BATCH_REPLICATION,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION);
  }

  @Test
  void testPreExecuteInvalidStage() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OMException omException = assertThrows(OMException.class, () ->
        doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
            BucketReplicationStageProto.INVALID_REPLICATION_STAGE,
            BucketReplicationStageProto.INCREMENTAL_REPLICATION));

    assertEquals(ResultCodes.BUCKET_REPLICATION_STAGE_MISMATCH, omException.getResult());

    omException = assertThrows(OMException.class, () ->
        doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
            BucketReplicationStageProto.BATCH_REPLICATION, BucketReplicationStageProto.INVALID_REPLICATION_STAGE));

    assertEquals(ResultCodes.BUCKET_REPLICATION_STAGE_MISMATCH, omException.getResult());
  }

  @Test
  void testValidateAndUpdateCacheSuccess() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OmBucketReplicationInfo bucketReplicationInfo = addBucketReplicationToCache(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);
    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStageProto.BATCH_REPLICATION,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION);
    OMBucketReplicationSetStageRequest omBucketReplicationSetStageRequest =
        new OMBucketReplicationSetStageRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetStageRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationStageResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationStage, omResponse.getCmdType());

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
    assertEquals(BucketReplicationStage.INCREMENTAL_REPLICATION,
        updatedBucketReplicationInfo.getBucketReplicationStage());
    assertEquals(bucketReplicationInfo.getCreationTime(), updatedBucketReplicationInfo.getCreationTime());
    assertEquals(bucketReplicationInfo.getObjectID(), updatedBucketReplicationInfo.getObjectID());
    assertEquals(bucketReplicationInfo.getInitialBatchReplicationInstance(),
        updatedBucketReplicationInfo.getInitialBatchReplicationInstance());
    assertEquals(bucketReplicationInfo.getIncrementalReplicationInstance(),
        updatedBucketReplicationInfo.getIncrementalReplicationInstance());
    assertEquals(bucketReplicationInfo.getLiveReplicationInstance(),
        updatedBucketReplicationInfo.getLiveReplicationInstance());
    assertNotEquals(bucketReplicationInfo.getUpdateID(), updatedBucketReplicationInfo.getUpdateID());
    assertEquals(modifiedRequest.getSetBucketReplicationStageRequest().getModificationTime(),
        updatedBucketReplicationInfo.getModificationTime());
  }

  @Test
  void testValidateAndUpdateCacheBucketReplicationNotExist() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStageProto.BATCH_REPLICATION,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION);
    OMBucketReplicationSetStageRequest omBucketReplicationSetStageRequest =
        new OMBucketReplicationSetStageRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetStageRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationStageResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_NOT_FOUND, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationStage, omResponse.getCmdType());
  }

  @Test
  void testValidateAndUpdateCacheReplicationStageMismatch() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    addBucketReplicationToCache(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStageProto.INCREMENTAL_REPLICATION,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION);
    OMBucketReplicationSetStageRequest omBucketReplicationSetStageRequest =
        new OMBucketReplicationSetStageRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetStageRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationStageResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_STAGE_MISMATCH, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationStage, omResponse.getCmdType());
  }

  private OmBucketReplicationInfo addBucketReplicationToCache(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName) {
    long creationTime = Time.now();
    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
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

  private OMRequest doPreExecute(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStageProto expectedReplicationStage,
      BucketReplicationStageProto newReplicationStage) throws Exception {

    OMRequest originalRequest = createSetBucketReplicationStageRequest(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName, expectedReplicationStage, newReplicationStage);

    OMBucketReplicationSetStageRequest omBucketReplicationSetStageRequest =
        new OMBucketReplicationSetStageRequest(originalRequest);

    OMRequest modifiedRequest = omBucketReplicationSetStageRequest.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  private OMRequest createSetBucketReplicationStageRequest(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStageProto expectedReplicationStage, BucketReplicationStageProto newReplicationStage) {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName).build();

    SetBucketReplicationStageRequest request =
        SetBucketReplicationStageRequest.newBuilder()
            .setBucketReplicationArgs(bucketReplicationArgs)
            .setExpectedReplicationStage(expectedReplicationStage)
            .setNewReplicationStage(newReplicationStage)
            .build();

    return OMRequest.newBuilder().setSetBucketReplicationStageRequest(request)
        .setCmdType(OzoneManagerProtocolProtos.Type.SetBucketReplicationStage)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {
    SetBucketReplicationStageRequest originalSetBucketReplicationStageRequest =
        originalRequest.getSetBucketReplicationStageRequest();
    SetBucketReplicationStageRequest updatedSetBucketReplicationStageRequest =
        modifiedRequest.getSetBucketReplicationStageRequest();

    BucketReplicationArgs originalBucketArgs = originalSetBucketReplicationStageRequest.getBucketReplicationArgs();
    BucketReplicationArgs updatedBucketArgs = updatedSetBucketReplicationStageRequest.getBucketReplicationArgs();

    assertEquals(originalBucketArgs.getVolumeName(), updatedBucketArgs.getVolumeName());
    assertEquals(originalBucketArgs.getBucketName(), updatedBucketArgs.getBucketName());
    assertEquals(originalBucketArgs.getTargetServiceId(), updatedBucketArgs.getTargetServiceId());
    assertEquals(originalBucketArgs.getTargetVolumeName(), updatedBucketArgs.getTargetVolumeName());
    assertEquals(originalBucketArgs.getTargetBucketName(), updatedBucketArgs.getTargetBucketName());

    assertEquals(originalSetBucketReplicationStageRequest.getExpectedReplicationStage(),
        updatedSetBucketReplicationStageRequest.getExpectedReplicationStage());
    assertEquals(originalSetBucketReplicationStageRequest.getNewReplicationStage(),
        updatedSetBucketReplicationStageRequest.getNewReplicationStage());
    assertTrue(updatedSetBucketReplicationStageRequest.hasModificationTime());
  }
}
