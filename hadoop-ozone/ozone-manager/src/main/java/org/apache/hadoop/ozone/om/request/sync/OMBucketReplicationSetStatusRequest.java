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
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.sync.OMBucketReplicationSetStatusResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationStatusProto;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStatusRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStatusResponse;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles bucket replication set status request.
 */
public class OMBucketReplicationSetStatusRequest extends OMClientRequest {
  private static final Logger LOG =
      LoggerFactory.getLogger(OMBucketReplicationSetStatusRequest.class);

  public OMBucketReplicationSetStatusRequest(OMRequest omRequest) {
    super(omRequest);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    SetBucketReplicationStatusRequest request =
        super.preExecute(ozoneManager).getSetBucketReplicationStatusRequest();
    BucketReplicationArgs bucketReplicationArgs = request.getBucketReplicationArgs();

    validateBucketReplicationArgs(bucketReplicationArgs, ozoneManager);
    // TODO(BR): Do some validation whether the replication status transition is valid

    // The ACL check can be moved of preExecute since it does not need to read from OM DB
    if (ozoneManager.getAclsEnabled()) {
      UserGroupInformation ugi = createUGIForApi();
      if (!ozoneManager.isAdmin(ugi)) {
        throw new OMException("Access denied for user " + ugi + ". "
            + "Only admin is allowed to setting bucket replication status.",
            OMException.ResultCodes.ACCESS_DENIED);
      }
    }
    long modificationTime = Time.now();

    if (request.getExpectedReplicationStatus().equals(BucketReplicationStatusProto.UNKNOWN_STATUS)) {
      throw new OMException("Unknown expected replication status", ResultCodes.BUCKET_REPLICATION_STATUS_MISMATCH);
    }

    if (request.getNewReplicationStatus().equals(BucketReplicationStatusProto.UNKNOWN_STATUS)) {
      throw new OMException("Unknown new replication status", ResultCodes.BUCKET_REPLICATION_STATUS_MISMATCH);
    }

    SetBucketReplicationStatusRequest.Builder setBucketReplicationStatusRequest = getOmRequest()
        .getSetBucketReplicationStatusRequest().toBuilder()
        .setModificationTime(modificationTime);

    return getOmRequest().toBuilder()
        .setUserInfo(getUserInfo())
        .setSetBucketReplicationStatusRequest(setBucketReplicationStatusRequest)
        .build();
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long transactionLogIndex = context.getIndex();
    OMMetrics omMetrics = ozoneManager.getMetrics();
    omMetrics.incNumSetBucketReplicationStatus();

    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();

    SetBucketReplicationStatusRequest setBucketReplicationStatusRequest =
        getOmRequest().getSetBucketReplicationStatusRequest();
    BucketReplicationArgs bucketReplicationArgs = setBucketReplicationStatusRequest.getBucketReplicationArgs();

    String volumeName = bucketReplicationArgs.getVolumeName();
    String bucketName = bucketReplicationArgs.getBucketName();
    String targetServiceId = bucketReplicationArgs.getTargetServiceId();
    String targetVolumeName = bucketReplicationArgs.getTargetVolumeName();
    String targetBucketName = bucketReplicationArgs.getTargetBucketName();

    BucketReplicationStatus expectedReplicationStatus = null;
    BucketReplicationStatus newReplicationStatus = null;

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

      expectedReplicationStatus = BucketReplicationStatus.fromProto(
          setBucketReplicationStatusRequest.getExpectedReplicationStatus());
      newReplicationStatus = BucketReplicationStatus.fromProto(
          setBucketReplicationStatusRequest.getNewReplicationStatus());

      // Check if the bucket replication already exists
      String bucketReplicationKey = metadataManager.getBucketReplicationKey(volumeName, bucketName,
          targetServiceId, targetVolumeName, targetBucketName);

      OmBucketReplicationInfo previousOmBucketReplicationInfo = metadataManager.getBucketReplicationInfoTable()
          .get(bucketReplicationKey);
      if (previousOmBucketReplicationInfo == null) {
        LOG.debug("Bucket replication with key {} does not exist", bucketReplicationKey);
        throw new OMException("Bucket replication does not exist", ResultCodes.BUCKET_REPLICATION_NOT_FOUND);
      }

      if (!previousOmBucketReplicationInfo.getBucketReplicationStatus().equals(expectedReplicationStatus)) {
        LOG.debug("Bucket replication {} status {} does not match with expected status {}",
            previousOmBucketReplicationInfo.getId(), previousOmBucketReplicationInfo.getBucketReplicationStatus(),
            expectedReplicationStatus);
        throw new OMException("Bucket replication status " +
            previousOmBucketReplicationInfo.getBucketReplicationStatus() +
            " does not match with expected status " + expectedReplicationStatus,
            ResultCodes.BUCKET_REPLICATION_STATUS_MISMATCH);
      }

      if (previousOmBucketReplicationInfo.getBucketReplicationStatus().equals(newReplicationStatus)) {
        LOG.warn("The new bucket replication {} status {} is the same as the current bucket replication status",
            previousOmBucketReplicationInfo.getId(), previousOmBucketReplicationInfo.getBucketReplicationStatus());
      }

      OmBucketReplicationInfo newBucketReplicationInfo = previousOmBucketReplicationInfo.toBuilder()
          .setUpdateID(transactionLogIndex)
          .setModificationTime(setBucketReplicationStatusRequest.getModificationTime())
          .setBucketReplicationStatus(newReplicationStatus)
          .build();

      // Update table cache
      metadataManager.getBucketReplicationInfoTable().addCacheEntry(
          new CacheKey<>(bucketReplicationKey),
          CacheValue.get(transactionLogIndex, newBucketReplicationInfo));

      omResponse.setSetBucketReplicationStatusResponse(
          SetBucketReplicationStatusResponse.newBuilder().build());
      omClientResponse = new OMBucketReplicationSetStatusResponse(
          omResponse.build(), newBucketReplicationInfo);
      result = Result.SUCCESS;
    } catch (IOException ex) {
      exception = ex;
      omClientResponse = new OMBucketReplicationSetStatusResponse(
          createErrorOMResponse(omResponse, exception));
      result = Result.FAILURE;
    } finally {
      if (acquiredBucketReplicationLock) {
        mergeOmLockDetails(
            metadataManager.getLock().releaseWriteLock(BUCKET_REPLICATION_LOCK,
                volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName));
      }
      if (acquiredBucketLock) {
        mergeOmLockDetails(
            metadataManager.getLock().releaseReadLock(BUCKET_LOCK, volumeName, bucketName));
      }
      if (omClientResponse != null) {
        omClientResponse.setOmLockDetails(getOmLockDetails());
      }
    }

    // Performing audit logging outside of the lock
    markForAudit(auditLogger, buildAuditMessage(OMAction.SET_BUCKET_REPLICATION_STATUS,
        auditMap, exception, userInfo));

    switch (result) {
    case SUCCESS:
      LOG.debug("Update bucket replication status success. Source Volume: {}, Source Bucket: {}, " +
              "Target Service ID: {}, Target Volume: {}, Target Bucket: {}, Expected Replication Status: {}, " +
              "New Replication Status: {}",
          volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
          expectedReplicationStatus, newReplicationStatus);
      break;
    case FAILURE:
      omMetrics.incNumSetBucketReplicationStatusFails();
      LOG.error("Update bucket replication status fails. Source Volume: {}, Source Bucket: {}, " +
              "Target Service ID: {}, Target Volume: {}, Target Bucket: {}, Expected Replication Status: {}, " +
              "New Replication Status: {}",
          volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
          expectedReplicationStatus, newReplicationStatus, exception);
      break;
    default:
      LOG.error("Unrecognized Result for OMBucketReplicationSetStatusRequest: {}", setBucketReplicationStatusRequest);
    }

    return omClientResponse;
  }
}
