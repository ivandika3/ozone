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
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteBucketReplicationRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link OMBucketReplicationDeleteRequest}.
 */
public class TestOMBucketReplicationDeleteRequest extends TestBucketReplicationRequest {

  @Test
  void testPreExecute() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();
    doPreExecute(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);
  }

  @Test
  void testPreExecuteWithSameTargetServiceId() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();
    OMException omException = assertThrows(OMException.class,
        () -> doPreExecute(volumeName, bucketName, OM_SERVICE_ID, targetVolumeName, targetBucketName));
    assertEquals(ResultCodes.INVALID_REQUEST, omException.getResult());
  }

  @Test
  void testValidateAndUpdateCacheSuccess() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    long now = Time.now();
    OmBucketReplicationInfo bucketReplicationInfo =
        OmBucketReplicationInfo.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setVolumeName(volumeName)
            .setBucketName(bucketName)
            .setTargetServiceId(targetServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStatus(BucketReplicationStatus.FAILED)
            .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
            .setCreationTime(now)
            .setModificationTime(now)
            .setObjectID(1L)
            .setUpdateID(1L)
            .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);

    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName);

    OMBucketReplicationDeleteRequest omBucketReplicationDeleteRequest =
        new OMBucketReplicationDeleteRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationDeleteRequest.validateAndUpdateCache(ozoneManager, 1L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getDeleteBucketReplicationResponse());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.DeleteBucketReplication, omResponse.getCmdType());

    assertFalse(omMetadataManager.getBucketReplicationInfoTable().isExist(bucketReplicationKey));
  }

  @Test
  void testValidateAndUpdateCacheBucketReplicationNotFound() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName);

    OMBucketReplicationDeleteRequest omBucketReplicationDeleteRequest =
        new OMBucketReplicationDeleteRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationDeleteRequest.validateAndUpdateCache(ozoneManager, 1L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getDeleteBucketReplicationResponse());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_NOT_FOUND, omResponse.getStatus());
    assertEquals(Type.DeleteBucketReplication, omResponse.getCmdType());
  }

  @Test
  void testValidateAndUpdateCacheInvalidStatus() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();

    long now = Time.now();
    OmBucketReplicationInfo bucketReplicationInfo =
        OmBucketReplicationInfo.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setVolumeName(volumeName)
            .setBucketName(bucketName)
            .setTargetServiceId(targetServiceId)
            .setTargetVolumeName(targetVolumeName)
            .setTargetBucketName(targetBucketName)
            .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
            .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
            .setCreationTime(now)
            .setModificationTime(now)
            .setObjectID(1L)
            .setUpdateID(1L)
            .build();

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);

    omMetadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey),
        CacheValue.get(1L, bucketReplicationInfo));

    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName);

    OMBucketReplicationDeleteRequest omBucketReplicationDeleteRequest =
        new OMBucketReplicationDeleteRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationDeleteRequest.validateAndUpdateCache(ozoneManager, 1L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getDeleteBucketReplicationResponse());
    assertEquals(OzoneManagerProtocolProtos.Status.BUCKET_REPLICATION_STATUS_MISMATCH, omResponse.getStatus());
    assertEquals(Type.DeleteBucketReplication, omResponse.getCmdType());

    assertTrue(omMetadataManager.getBucketReplicationInfoTable().isExist(bucketReplicationKey));
  }

  private OMRequest doPreExecute(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName) throws Exception {
    OMRequest originalRequest = createDeleteBucketReplicationRequest(
        volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);

    OMBucketReplicationDeleteRequest omBucketReplicationDeleteRequest =
        new OMBucketReplicationDeleteRequest(originalRequest);

    OMRequest modifiedRequest =
        omBucketReplicationDeleteRequest.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  private OMRequest createDeleteBucketReplicationRequest(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName) {
    BucketReplicationArgs.Builder builder = BucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName);

    return OMRequest.newBuilder().setDeleteBucketReplicationRequest(
            DeleteBucketReplicationRequest.newBuilder().setBucketReplicationArgs(builder))
        .setCmdType(OzoneManagerProtocolProtos.Type.DeleteBucketReplication)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {
    BucketReplicationArgs original = originalRequest.getDeleteBucketReplicationRequest().getBucketReplicationArgs();
    BucketReplicationArgs updated = modifiedRequest.getDeleteBucketReplicationRequest().getBucketReplicationArgs();

    assertEquals(original.getVolumeName(), updated.getVolumeName());
    assertEquals(original.getBucketName(), updated.getBucketName());
    assertEquals(original.getTargetServiceId(), updated.getTargetServiceId());
    assertEquals(original.getTargetVolumeName(), updated.getTargetVolumeName());
    assertEquals(original.getTargetBucketName(), updated.getTargetBucketName());
  }
}
