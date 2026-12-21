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
import org.apache.commons.lang3.StringUtils;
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
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationInstance;
import org.apache.hadoop.ozone.om.helpers.OmInitialBatchReplicationInstance;
import org.apache.hadoop.ozone.om.helpers.OmLiveReplicationInstance;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.om.request.util.OmResponseUtil;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.om.response.sync.OMBucketReplicationSetInstanceResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.IncrementalReplicationInstance;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.InitialBatchReplicationInstance;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationInstanceRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationInstanceResponse;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles bucket replication set instance request.
 */
public class OMBucketReplicationSetInstanceRequest extends OMClientRequest {
  private static final Logger LOG =
      LoggerFactory.getLogger(OMBucketReplicationSetInstanceRequest.class);

  public OMBucketReplicationSetInstanceRequest(OMRequest omRequest) {
    super(omRequest);
  }

  @Override
  public OMRequest preExecute(OzoneManager ozoneManager) throws IOException {
    SetBucketReplicationInstanceRequest request =
        super.preExecute(ozoneManager).getSetBucketReplicationInstanceRequest();
    BucketReplicationArgs bucketReplicationArgs = request.getBucketReplicationArgs();

    validateBucketReplicationArgs(bucketReplicationArgs, ozoneManager);

    BucketReplicationStage bucketReplicationStage = BucketReplicationStage.fromProto(request.getReplicationStage());

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      if (request.hasIncrementalReplicationInstance() || request.hasLiveReplicationInstance()) {
        throw new OMException("The set replication instance is for stage " + bucketReplicationStage + ", " +
            "but other replication instance is specified", ResultCodes.INVALID_REQUEST);
      }
      if (!request.hasInitialBatchReplicationInstance()) {
        // This means that we want to delete the initial batch replication instance
        break;
      }
      InitialBatchReplicationInstance initialBatchReplicationInstance = request.getInitialBatchReplicationInstance();
      if (StringUtils.isBlank(initialBatchReplicationInstance.getSnapshotName())) {
        throw new OMException("Snapshot name needs to be specified", ResultCodes.INVALID_REQUEST);
      }
      break;
    case INCREMENTAL_REPLICATION:
      if (request.hasInitialBatchReplicationInstance() || request.hasLiveReplicationInstance()) {
        throw new OMException("The set replication instance is for stage " + bucketReplicationStage + ", " +
            "but other replication instance is specified", ResultCodes.INVALID_REQUEST);
      }
      if (!request.hasIncrementalReplicationInstance()) {
        // This means that we want to delete the incremental replication instance (e.g. after previous
        // incremental replication instance is done
        break;
      }
      IncrementalReplicationInstance incrementalReplicationInstance = request.getIncrementalReplicationInstance();
      if (StringUtils.isBlank(incrementalReplicationInstance.getFromSnapshot())) {
        throw new OMException("From snapshot name needs to be specified", ResultCodes.INVALID_REQUEST);
      }
      if (StringUtils.isBlank(incrementalReplicationInstance.getToSnapshot())) {
        throw new OMException("To snapshot name needs to be specified", ResultCodes.INVALID_REQUEST);
      }
      break;
    case LIVE_REPLICATION:
      // TODO(BR): Validate when live replication is supported
      throw new OMException("Live replication is not supported yet", ResultCodes.INVALID_REQUEST);
    default:
      throw new OMException("Unknown bucket replication stage " + bucketReplicationStage,
          ResultCodes.INVALID_REQUEST);
    }

    // The ACL check can be moved of preExecute since it does not need to read from OM DB
    if (ozoneManager.getAclsEnabled()) {
      UserGroupInformation ugi = createUGIForApi();
      if (!ozoneManager.isAdmin(ugi)) {
        throw new OMException("Access denied for user " + ugi + ". "
            + "Only admin is allowed to set bucket replication instance.",
            OMException.ResultCodes.ACCESS_DENIED);
      }
    }

    return getOmRequest().toBuilder().setUserInfo(getUserInfo())
        .setSetBucketReplicationInstanceRequest(
            request.toBuilder().setModificationTime(Time.now()).build())
        .build();
  }

  @Override
  public OMClientResponse validateAndUpdateCache(OzoneManager ozoneManager, ExecutionContext context) {
    final long transactionLogIndex = context.getIndex();
    OMMetrics omMetrics = ozoneManager.getMetrics();

    OMMetadataManager metadataManager = ozoneManager.getMetadataManager();

    SetBucketReplicationInstanceRequest setBucketReplicationInstanceRequest = getOmRequest()
        .getSetBucketReplicationInstanceRequest();
    BucketReplicationArgs bucketReplicationArgs = setBucketReplicationInstanceRequest.getBucketReplicationArgs();
    BucketReplicationStage bucketReplicationStage = BucketReplicationStage.fromProto(
        setBucketReplicationInstanceRequest.getReplicationStage());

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

    boolean isRemoveInstance = false;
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
      auditMap.putIfAbsent(OzoneConsts.BUCKET_REPLICATION_STAGE, bucketReplicationStage.toString());

      // Check if the bucket replication exists
      String bucketReplicationKey = metadataManager.getBucketReplicationKey(volumeName, bucketName,
          targetServiceId, targetVolumeName, targetBucketName);

      OmBucketReplicationInfo dbBucketReplicationInfo = metadataManager.getBucketReplicationInfoTable()
          .get(bucketReplicationKey);
      if (dbBucketReplicationInfo == null) {
        LOG.debug("Bucket replication with key {} does not exist", bucketReplicationKey);
        throw new OMException("Bucket replication does not exist", ResultCodes.BUCKET_REPLICATION_NOT_FOUND);
      }

      if (!dbBucketReplicationInfo.getBucketReplicationStage().equals(bucketReplicationStage)) {
        LOG.debug("Bucket replication stage {} does not match with expected stage {}",
            dbBucketReplicationInfo.getBucketReplicationStage(), bucketReplicationStage);
        throw new OMException("Bucket replication stage " + dbBucketReplicationInfo.getBucketReplicationStage() +
            " does not match with expected stage " + bucketReplicationStage,
            ResultCodes.BUCKET_REPLICATION_STAGE_MISMATCH);
      }

      // TODO(BR): Handle there is a replication instance that was overwritten
      OmBucketReplicationInfo.Builder builder = dbBucketReplicationInfo.toBuilder();
      isRemoveInstance = setReplicationInstance(builder, setBucketReplicationInstanceRequest, bucketReplicationStage);

      OmBucketReplicationInfo updatedBucketReplicationInfo = builder
          .setUpdateID(transactionLogIndex)
          .setModificationTime(setBucketReplicationInstanceRequest.getModificationTime())
          .build();

      // Update table cache
      metadataManager.getBucketReplicationInfoTable().addCacheEntry(
          new CacheKey<>(bucketReplicationKey),
          CacheValue.get(transactionLogIndex, updatedBucketReplicationInfo));

      omResponse.setSetBucketReplicationInstanceResponse(
          SetBucketReplicationInstanceResponse.newBuilder().build());
      omClientResponse = new OMBucketReplicationSetInstanceResponse(omResponse.build(),
          updatedBucketReplicationInfo);
      result = Result.SUCCESS;
    } catch (IOException ex) {
      exception = ex;
      omClientResponse = new OMBucketReplicationSetInstanceResponse(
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
    auditMap.put("isRemoveInstance", String.valueOf(isRemoveInstance));
    markForAudit(auditLogger, buildAuditMessage(OMAction.SET_BUCKET_REPLICATION_INSTANCE,
        auditMap, exception, userInfo));

    switch (result) {
    case SUCCESS:
      omMetrics.incNumSetReplicationInstance(bucketReplicationStage);
      LOG.debug("Set bucket replication instance. Source Volume: {}, Source Bucket: {}, " +
              "Target Service ID: {}, Target Volume: {}, Target Bucket: {}, Bucket Replication Stage: {}",
          volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName, bucketReplicationStage);
      break;
    case FAILURE:
      omMetrics.incNumSetReplicationInstanceFails(bucketReplicationStage);
      LOG.error("Set bucket replication instance fails. Source Volume: {}, Source Bucket: {}, " +
              "Target Service ID: {}, Target Volume: {}, Target Bucket: {}, Bucket Replication Stage: {}",
          volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName,
          bucketReplicationStage, exception);
      break;
    default:
      LOG.error("Unrecognized Result for {}: {}", OMBucketReplicationSetInstanceRequest.class.getSimpleName(),
          setBucketReplicationInstanceRequest);
    }
    return omClientResponse;
  }

  /**
   * Set the replication instance of the stage, or remove it if the request does not contain the instance.
   * @return true if the replication instance is removed.
   */
  private static boolean setReplicationInstance(OmBucketReplicationInfo.Builder builder,
      SetBucketReplicationInstanceRequest request, BucketReplicationStage bucketReplicationStage)
      throws OMException {
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      if (request.hasInitialBatchReplicationInstance()) {
        builder.setInitialBatchReplicationInstance(OmInitialBatchReplicationInstance.getFromProtobuf(
            request.getInitialBatchReplicationInstance()));
        return false;
      }
      builder.setInitialBatchReplicationInstance(null);
      return true;
    case INCREMENTAL_REPLICATION:
      if (request.hasIncrementalReplicationInstance()) {
        builder.setIncrementalReplicationInstance(OmIncrementalReplicationInstance.getFromProtobuf(
            request.getIncrementalReplicationInstance()));
        return false;
      }
      builder.setIncrementalReplicationInstance(null);
      return true;
    case LIVE_REPLICATION:
      if (request.hasLiveReplicationInstance()) {
        builder.setLiveReplicationInstance(OmLiveReplicationInstance.getFromProtobuf(
            request.getLiveReplicationInstance()));
        return false;
      }
      builder.setLiveReplicationInstance(null);
      return true;
    default:
      throw new OMException("Unknown bucket replication stage " + bucketReplicationStage,
          ResultCodes.INVALID_REQUEST);
    }
  }
}
