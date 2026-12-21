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
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationStatusProto;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStatusRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link OMBucketReplicationSetStatusRequest}.
 */
public class TestOMBucketReplicationSetStatusRequest extends TestBucketReplicationRequest {

  @Test
  void testPreExecute() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
        BucketReplicationStatusProto.STARTING,
        BucketReplicationStatusProto.RUNNING);
  }

  @Test
  void testPreExecuteInvalidStatus() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OMException omException = assertThrows(OMException.class, () ->
        doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
            BucketReplicationStatusProto.UNKNOWN_STATUS, BucketReplicationStatusProto.STARTING));

    assertEquals(ResultCodes.BUCKET_REPLICATION_STATUS_MISMATCH, omException.getResult());

    omException = assertThrows(OMException.class, () ->
        doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
            BucketReplicationStatusProto.RESUMING, BucketReplicationStatusProto.UNKNOWN_STATUS));

    assertEquals(ResultCodes.BUCKET_REPLICATION_STATUS_MISMATCH, omException.getResult());
  }

  @Test
  void testValidateAndUpdateCacheSuccess() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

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

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStatusProto.RUNNING, BucketReplicationStatusProto.FAILING);
    OMBucketReplicationSetStatusRequest omBucketReplicationSetStatusRequest =
        new OMBucketReplicationSetStatusRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetStatusRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationStatusResponse());
    assertTrue(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationStatus, omResponse.getCmdType());

    OmBucketReplicationInfo updatedBucketReplicationInfo =
        omMetadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertEquals(bucketReplicationInfo.getId(), updatedBucketReplicationInfo.getId());
    assertEquals(bucketReplicationInfo.getVolumeName(), updatedBucketReplicationInfo.getVolumeName());
    assertEquals(bucketReplicationInfo.getBucketName(), updatedBucketReplicationInfo.getBucketName());
    assertEquals(bucketReplicationInfo.getTargetServiceId(), updatedBucketReplicationInfo.getTargetServiceId());
    assertEquals(bucketReplicationInfo.getTargetVolumeName(), updatedBucketReplicationInfo.getTargetVolumeName());
    assertEquals(bucketReplicationInfo.getTargetBucketName(), updatedBucketReplicationInfo.getTargetBucketName());
    assertNotEquals(bucketReplicationInfo.getBucketReplicationStatus(),
        updatedBucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(BucketReplicationStatus.FAILING, updatedBucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(bucketReplicationInfo.getBucketReplicationStage(),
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
    assertEquals(modifiedRequest.getSetBucketReplicationStatusRequest().getModificationTime(),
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
        targetBucketName, BucketReplicationStatusProto.RUNNING, BucketReplicationStatusProto.FAILING);
    OMBucketReplicationSetStatusRequest omBucketReplicationSetStatusRequest =
        new OMBucketReplicationSetStatusRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetStatusRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationStatusResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_NOT_FOUND, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationStatus, omResponse.getCmdType());
  }

  @Test
  void testValidateAndUpdateCacheReplicationStatusMismatch() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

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

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, BucketReplicationStatusProto.FAILING, BucketReplicationStatusProto.FAILED);
    OMBucketReplicationSetStatusRequest omBucketReplicationSetStatusRequest =
        new OMBucketReplicationSetStatusRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationSetStatusRequest.validateAndUpdateCache(ozoneManager, 2L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getSetBucketReplicationStatusResponse());
    assertFalse(omResponse.getSuccess());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_STATUS_MISMATCH, omResponse.getStatus());
    assertEquals(Type.SetBucketReplicationStatus, omResponse.getCmdType());
  }

  private OMRequest doPreExecute(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStatusProto expectedReplicationStatus,
      BucketReplicationStatusProto newReplicationStatus) throws Exception {

    OMRequest originalRequest = createSetBucketReplicationStatusRequest(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName, expectedReplicationStatus, newReplicationStatus);

    OMBucketReplicationSetStatusRequest omBucketReplicationSetStatusRequest =
        new OMBucketReplicationSetStatusRequest(originalRequest);

    OMRequest modifiedRequest = omBucketReplicationSetStatusRequest.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  private OMRequest createSetBucketReplicationStatusRequest(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName,
      BucketReplicationStatusProto expectedReplicationStatus, BucketReplicationStatusProto newReplicationStatus) {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName).build();

    SetBucketReplicationStatusRequest request =
        SetBucketReplicationStatusRequest.newBuilder()
            .setBucketReplicationArgs(bucketReplicationArgs)
            .setExpectedReplicationStatus(expectedReplicationStatus)
            .setNewReplicationStatus(newReplicationStatus)
            .build();

    return OMRequest.newBuilder().setSetBucketReplicationStatusRequest(request)
        .setCmdType(OzoneManagerProtocolProtos.Type.SetBucketReplicationStatus)
        .setClientId(UUID.randomUUID().toString())
        .build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {
    SetBucketReplicationStatusRequest originalSetBucketReplicationStatusRequest =
        originalRequest.getSetBucketReplicationStatusRequest();
    SetBucketReplicationStatusRequest updatedSetBucketReplicationStatusRequest =
        modifiedRequest.getSetBucketReplicationStatusRequest();

    BucketReplicationArgs originalBucketArgs = originalSetBucketReplicationStatusRequest.getBucketReplicationArgs();
    BucketReplicationArgs updatedBucketArgs = updatedSetBucketReplicationStatusRequest.getBucketReplicationArgs();

    assertEquals(originalBucketArgs.getVolumeName(), updatedBucketArgs.getVolumeName());
    assertEquals(originalBucketArgs.getBucketName(), updatedBucketArgs.getBucketName());
    assertEquals(originalBucketArgs.getTargetServiceId(), updatedBucketArgs.getTargetServiceId());
    assertEquals(originalBucketArgs.getTargetVolumeName(), updatedBucketArgs.getTargetVolumeName());
    assertEquals(originalBucketArgs.getTargetBucketName(), updatedBucketArgs.getTargetBucketName());

    assertEquals(originalSetBucketReplicationStatusRequest.getExpectedReplicationStatus(),
        updatedSetBucketReplicationStatusRequest.getExpectedReplicationStatus());
    assertEquals(originalSetBucketReplicationStatusRequest.getNewReplicationStatus(),
        updatedSetBucketReplicationStatusRequest.getNewReplicationStatus());
    assertTrue(updatedSetBucketReplicationStatusRequest.hasModificationTime());
  }
}
