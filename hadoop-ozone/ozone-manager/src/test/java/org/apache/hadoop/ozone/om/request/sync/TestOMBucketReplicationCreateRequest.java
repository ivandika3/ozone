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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.UUID;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.CreateBucketReplicationRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link OMBucketReplicationCreateRequest}.
 */
public class TestOMBucketReplicationCreateRequest extends TestBucketReplicationRequest {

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
    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName);

    OMBucketReplicationCreateRequest omBucketReplicationCreateRequest =
        new OMBucketReplicationCreateRequest(modifiedRequest);
    OMClientResponse omClientResponse = omBucketReplicationCreateRequest.validateAndUpdateCache(ozoneManager, 1L);
    OMResponse omResponse = omClientResponse.getOMResponse();

    assertNotNull(omResponse.getCreateBucketReplicationResponse());
    assertEquals(OzoneManagerProtocolProtos.Status.OK, omResponse.getStatus());
    assertEquals(Type.CreateBucketReplication, omResponse.getCmdType());

    String bucketReplicationKey = omMetadataManager.getBucketReplicationKey(volumeName, bucketName,
        targetServiceId, targetVolumeName, targetBucketName);
    OmBucketReplicationInfo bucketReplicationInfo =
        omMetadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertNotNull(bucketReplicationInfo.getId());
    assertEquals(volumeName, bucketReplicationInfo.getVolumeName());
    assertEquals(bucketName, bucketReplicationInfo.getBucketName());
    assertEquals(targetServiceId, bucketReplicationInfo.getTargetServiceId());
    assertEquals(targetVolumeName, bucketReplicationInfo.getTargetVolumeName());
    assertEquals(targetBucketName, bucketReplicationInfo.getTargetBucketName());
    assertEquals(BucketReplicationStatus.STARTING, bucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(BucketReplicationStage.BATCH_REPLICATION, bucketReplicationInfo.getBucketReplicationStage());

    assertNull(bucketReplicationInfo.getInitialBatchReplicationInstance());
    assertNull(bucketReplicationInfo.getIncrementalReplicationInstance());
    assertNull(bucketReplicationInfo.getLiveReplicationInstance());
    assertEquals(modifiedRequest.getCreateBucketReplicationRequest().getBucketReplicationArgs().getModificationTime(),
        bucketReplicationInfo.getCreationTime());
    assertEquals(modifiedRequest.getCreateBucketReplicationRequest().getBucketReplicationArgs().getModificationTime(),
        bucketReplicationInfo.getModificationTime());
    assertEquals(1L, bucketReplicationInfo.getUpdateID());
  }

  @Test
  void testValidateAndUpdateCacheBucketReplicationAlreadyExists() throws Exception {
    String volumeName = "source-volume-" + UUID.randomUUID();
    String bucketName = "source-bucket-" + UUID.randomUUID();
    String targetServiceId = "targetServiceId";
    String targetVolumeName = "target-volume-" + UUID.randomUUID();
    String targetBucketName = "target-bucket-" + UUID.randomUUID();
    OMRequest modifiedRequest = doPreExecute(volumeName, bucketName, targetServiceId,
        targetVolumeName, targetBucketName);

    OMBucketReplicationCreateRequest omBucketReplicationCreateRequest =
        new OMBucketReplicationCreateRequest(modifiedRequest);
    omBucketReplicationCreateRequest.validateAndUpdateCache(ozoneManager, 1L);

    OMClientResponse omClientResponse = omBucketReplicationCreateRequest.validateAndUpdateCache(ozoneManager, 2L);

    OMResponse omResponse = omClientResponse.getOMResponse();
    assertNotNull(omResponse.getCreateBucketReplicationResponse());
    assertEquals(Status.BUCKET_REPLICATION_ALREADY_EXISTS, omResponse.getStatus());
  }

  private OMRequest doPreExecute(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName) throws Exception {
    OMRequest originalRequest = createCreateBucketReplicationRequest(
        volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);

    OMBucketReplicationCreateRequest omBucketReplicationCreateRequest =
        new OMBucketReplicationCreateRequest(originalRequest);

    OMRequest modifiedRequest =
        omBucketReplicationCreateRequest.preExecute(ozoneManager);
    verifyRequest(modifiedRequest, originalRequest);

    return modifiedRequest;
  }

  private OMRequest createCreateBucketReplicationRequest(String volumeName, String bucketName,
      String targetServiceId, String targetVolumeName, String targetBucketName) {
    BucketReplicationArgs.Builder builder = BucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName);

    return OMRequest.newBuilder().setCreateBucketReplicationRequest(
            CreateBucketReplicationRequest.newBuilder().setBucketReplicationArgs(builder))
        .setCmdType(OzoneManagerProtocolProtos.Type.CreateBucketReplication)
        .setClientId(UUID.randomUUID().toString()).build();
  }

  private void verifyRequest(OMRequest modifiedRequest, OMRequest originalRequest) {
    BucketReplicationArgs original = originalRequest.getCreateBucketReplicationRequest().getBucketReplicationArgs();
    BucketReplicationArgs updated = modifiedRequest.getCreateBucketReplicationRequest().getBucketReplicationArgs();

    assertEquals(original.getVolumeName(), updated.getVolumeName());
    assertEquals(original.getBucketName(), updated.getBucketName());
    assertEquals(original.getTargetServiceId(), updated.getTargetServiceId());
    assertEquals(original.getTargetVolumeName(), updated.getTargetVolumeName());
    assertEquals(original.getTargetBucketName(), updated.getTargetBucketName());
  }

}
