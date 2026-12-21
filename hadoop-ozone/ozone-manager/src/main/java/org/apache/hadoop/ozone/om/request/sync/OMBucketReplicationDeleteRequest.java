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

import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_LOCK;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_REPLICATION_LOCK;
import static org.apache.hadoop.ozone.om.request.sync.OMBucketReplicationRequestUtils.validateBucketReplicationArgs;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.OMAction;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OMMetrics;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.ResolvedBucket;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.execution.flowcontrol.ExecutionContext;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.sync.OMBucketReplicationDeleteResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteBucketReplicationRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DeleteBucketReplicationResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles bucket replication delete request.
 * TODO(BR): In the future we might need to add more logics:
 *  - Cleanup pending tasks first before allowing the bucket replication to prevent garbage in OM DB
 */
public class OMBucketReplicationDeleteRequest extends OMClientRequest {
  private static final Logger LOG =
      LoggerFactory.getLogger(OMBucketReplicationDeleteRequest.class);

  public OMBucketReplicationDeleteRequest(OMRequest omRequest) {
    super(omRequest);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    DeleteBucketReplicationRequest request =
        super.preExecute(ozoneManager).getDeleteBucketReplicationRequest();
    BucketReplicationArgs bucketReplicationArgs = request.getBucketReplicationArgs();

    validateBucketReplicationArgs(bucketReplicationArgs, ozoneManager);

    // The ACL check can be moved of preExecute since it does not need to read from OM DB
    if (ozoneManager.getAclsEnabled()) {
      UserGroupInformation ugi = createUGIForApi();
      if (!ozoneManager.isAdmin(ugi)) {
        throw new OMException("Access denied for user " + ugi + ". "
            + "Only admin is allowed to delete bucket replication.",
            OMException.ResultCodes.ACCESS_DENIED);
      }
    }

    DeleteBucketReplicationRequest.Builder newRequest = request.toBuilder();
    BucketReplicationArgs.Builder newBucketReplicationArgs = bucketReplicationArgs.toBuilder();

    // Set creation time and modification time
    long initialTime = Time.now();
    newBucketReplicationArgs.setModificationTime(initialTime);

    newRequest.setBucketReplicationArgs(newBucketReplicationArgs.build());

    return getOmRequest().toBuilder().setUserInfo(getUserInfo())
        .setDeleteBucketReplicationRequest(newRequest.build()).build();
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long transactionLogIndex = context.getIndex();
    OMMetrics omMetrics = ozoneManager.getMetrics();
    omMetrics.incNumDeleteBucketReplication();

    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();

    DeleteBucketReplicationRequest deleteBucketReplicationRequest = getOmRequest()
        .getDeleteBucketReplicationRequest();
    BucketReplicationArgs bucketReplicationArgs = deleteBucketReplicationRequest.getBucketReplicationArgs();

    String volumeName = bucketReplicationArgs.getVolumeName();
    String bucketName = bucketReplicationArgs.getBucketName();
    String targetServiceId = bucketReplicationArgs.getTargetServiceId();
    String targetVolumeName = bucketReplicationArgs.getTargetVolumeName();
    String targetBucketName = bucketReplicationArgs.getTargetBucketName();

    OMResponse.Builder omResponse = OmResponseUtil.getOMResponseBuilder(getOmRequest());

    AuditLogger auditLogger = ozoneManager.getAuditLogger();
    Map<String, String> auditMap = new HashMap<>();

    OzoneManagerProtocolProtos.UserInfo userInfo = getOmRequest().getUserInfo();
    Exception exception = null;
    boolean acquiredBucketLock = false;
    boolean acquiredBucketReplicationLock = false;
    OMClientResponse omClientResponse = null;
    Result result = null;

    try {
      ResolvedBucket resolvedSourceBucket = ozoneManager.resolveBucketLink(
          Pair.of(volumeName, bucketName), false);
      volumeName = resolvedSourceBucket.realVolume();
      bucketName = resolvedSourceBucket.realBucket();

      mergeOmLockDetails(metadataManager.getLock().acquireReadLock(
          BUCKET_LOCK, volumeName, bucketName));
      acquiredBucketLock = getOmLockDetails().isLockAcquired();

      mergeOmLockDetails(metadataManager.getLock().acquireWriteLock(
          BUCKET_REPLICATION_LOCK, volumeName, bucketName, targetServiceId,
          targetVolumeName, targetBucketName));
      acquiredBucketReplicationLock = getOmLockDetails().isLockAcquired();

      auditMap.putIfAbsent(OzoneConsts.VOLUME, resolvedSourceBucket.requestedVolume());
      auditMap.putIfAbsent(OzoneConsts.BUCKET, resolvedSourceBucket.requestedBucket());
      if (resolvedSourceBucket.isLink()) {
        auditMap.putIfAbsent(OzoneConsts.SOURCE_VOLUME, volumeName);
        auditMap.putIfAbsent(OzoneConsts.SOURCE_BUCKET, bucketName);
      }
      auditMap.putIfAbsent(OzoneConsts.TARGET_SERVICE_ID, targetServiceId);
      auditMap.putIfAbsent(OzoneConsts.TARGET_VOLUME, targetVolumeName);
      auditMap.putIfAbsent(OzoneConsts.TARGET_BUCKET, targetBucketName);

      String bucketReplicationKey = metadataManager.getBucketReplicationKey(volumeName, bucketName,
          targetServiceId, targetVolumeName, targetBucketName);

      OmBucketReplicationInfo bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable()
          .get(bucketReplicationKey);

      if (bucketReplicationInfo == null) {
        LOG.debug("Bucket replication with key {} does not exist", bucketReplicationKey);
        throw new OMException("Bucket replication does not exist", ResultCodes.BUCKET_REPLICATION_NOT_FOUND);
      }

      if (!bucketReplicationInfo.getBucketReplicationStatus().isStoppedOrFailed()) {
        LOG.debug("Bucket replication status {} with key {} is not STOPPED or FAILED, " +
                "so bucket replication cannot be deleted yet",
            bucketReplicationInfo.getBucketReplicationStatus(), bucketReplicationKey);
        throw new OMException("Bucket replication cannot be deleted since the status has not reached STOPPED or FAILED",
            ResultCodes.BUCKET_REPLICATION_STATUS_MISMATCH);
      }

      // Update table cache
      metadataManager.getBucketReplicationInfoTable().addCacheEntry(
          new CacheKey<>(bucketReplicationKey),
          CacheValue.get(transactionLogIndex));

      omResponse.setDeleteBucketReplicationResponse(
          DeleteBucketReplicationResponse.newBuilder().build());

      omClientResponse = new OMBucketReplicationDeleteResponse(omResponse.build(), bucketReplicationKey);
      result = Result.SUCCESS;
    } catch (IOException ex) {
      exception = ex;
      omClientResponse = new OMBucketReplicationDeleteResponse(
          createErrorOMResponse(omResponse, exception));
      result = Result.FAILURE;
    } finally {
      if (acquiredBucketReplicationLock) {
        mergeOmLockDetails(
            metadataManager.getLock().releaseWriteLock(BUCKET_REPLICATION_LOCK,
                volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName)
        );
      }
      if (acquiredBucketLock) {
        metadataManager.getLock().releaseReadLock(BUCKET_LOCK, volumeName, bucketName);
      }
      if (omClientResponse != null) {
        omClientResponse.setOmLockDetails(getOmLockDetails());
      }
    }

    // Performing audit logging outside of the lock
    markForAudit(auditLogger, buildAuditMessage(OMAction.DELETE_BUCKET_REPLICATION,
        auditMap, exception, userInfo));

    switch (result) {
    case SUCCESS:
      LOG.debug("Delete bucket replication success. Source Volume: {}, Source Bucket: {}, " +
              "Target Service ID: {}, Target Volume: {}, Target Bucket: {}",
          volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);
      break;
    case FAILURE:
      omMetrics.incNumDeleteBucketReplicationFails();
      LOG.error("Delete bucket replication fails. Source Volume: {}, Source Bucket: {}, " +
              "Target Service ID: {}, Target Volume: {}, Target Bucket: {}",
          volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName, exception);
      break;
    default:
      LOG.error("Unrecognized Result for OMBucketReplicationDeleteRequest: {}", deleteBucketReplicationRequest);
    }
    return omClientResponse;
  }
}
