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

package org.apache.hadoop.ozone.om.sync;

import com.google.common.base.Preconditions;
import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.ratis.utils.OzoneManagerRatisUtils;
import org.apache.hadoop.ozone.om.request.OMClientRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskUpdateRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateEntry;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReplicationTaskUpdateArgs.TaskUpdateType;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStageRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.SetBucketReplicationStatusRequest;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.util.Time;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.util.function.CheckedSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility methods for bucket replication.
 */
public final class BucketReplicationUtils {

  private static final Logger LOG = LoggerFactory.getLogger(BucketReplicationUtils.class);

  private BucketReplicationUtils() {
  }

  public static boolean containsWritableAcl(OzoneAcl ozoneAcl) {
    List<ACLType> aclTypes = ozoneAcl.getAclList();
    for (ACLType aclType : aclTypes) {
      if (aclType.equals(ACLType.WRITE) || aclType.equals(ACLType.WRITE_ACL) ||
          aclType.equals(ACLType.CREATE) || aclType.equals(ACLType.DELETE) ||
          aclType.equals(ACLType.ALL)) {
        return true;
      }
    }
    return false;
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public static void sendTaskUpdateRequest(
      OzoneManager ozoneManager,
      ClientId clientId,
      long callId,
      OmBucketReplicationArgs bucketReplicationArgs,
      OmBucketReplicationInfo omBucketReplicationInfo,
      TaskUpdateType taskUpdateType,
      List<TaskUpdateEntry> taskUpdateEntries,
      ResultCodes failResultCodes) throws Exception {
    ReplicationTaskUpdateArgs.Builder taskUpdateArgs = ReplicationTaskUpdateArgs.newBuilder()
        .setBucketReplicationArgs(bucketReplicationArgs.toProtobuf())
        .setBucketReplicationId(omBucketReplicationInfo.getId())
        .setReplicationStage(omBucketReplicationInfo.getBucketReplicationStage().toProto())
        .setTaskUpdateType(taskUpdateType)
        .addAllTaskUpdateEntries(taskUpdateEntries);

    BucketReplicationTaskUpdateRequest request =
        BucketReplicationTaskUpdateRequest.newBuilder()
            .setTaskUpdateArgs(taskUpdateArgs)
            .build();

    OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.BucketReplicationTaskUpdate)
        .setBucketReplicationTaskUpdateRequest(request)
        .setClientId(clientId.toString())
        .build();

    // perform preExecute as ratis submit do not perform preExecute
    OMClientRequest omClientRequest = OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager);
    omRequest = omClientRequest.preExecute(ozoneManager);

    OMResponse omResponse = OzoneManagerRatisUtils.submitRequest(ozoneManager, omRequest, clientId, callId);
    if (omResponse == null) {
      throw new OMException("No response for command update request with type " + taskUpdateType +
          " for bucket replication args " + bucketReplicationArgs, failResultCodes);
    }

    if (omResponse.getSuccess()) {
      LOG.debug("Successfully submit command update request with type {} for bucket replication args {}",
          taskUpdateType, bucketReplicationArgs);
    } else {
      throw new OMException("Failed command update request with type " + taskUpdateType +
          " for bucket replication args " + bucketReplicationArgs, failResultCodes);
    }
  }

  public static boolean isReplicationStageFinished(BucketReplicationManager bucketReplicationManager,
      BucketReplicationStage bucketReplicationStage, String bucketReplicationId) throws IOException {
    // If there are no more outstanding tasks, we can conclude that the replication stage
    // is finished, and we can continue to the next replication stage.
    // TODO(BR): We need to update this when we introduce new status (e.g SENDING, etc)
    return !hasOutstandingTasks(bucketReplicationManager, bucketReplicationId, bucketReplicationStage,
        EnumSet.of(TaskStatus.PENDING, TaskStatus.EXECUTING, TaskStatus.FAILED));
  }

  /**
   * Run the preExecute of the request (Ratis submit does not run preExecute) and submit it to the
   * OM Ratis server.
   */
  public static OMResponse submitRequest(OzoneManager ozoneManager, OMRequest omRequest, ClientId clientId,
      long callId) throws IOException, ServiceException {
    OMClientRequest omClientRequest = OzoneManagerRatisUtils.createClientRequest(omRequest, ozoneManager);
    OMRequest preExecutedRequest = omClientRequest.preExecute(ozoneManager);
    return OzoneManagerRatisUtils.submitRequest(ozoneManager, preExecutedRequest, clientId, callId);
  }

  public static void updateReplicationStage(
      OzoneManager ozoneManager,
      ClientId clientId,
      long callId,
      OmBucketReplicationArgs bucketReplicationArgs,
      BucketReplicationStage currentStage, BucketReplicationStage nextStage,
      ResultCodes failResultCodes) throws Exception {
    SetBucketReplicationStageRequest request =
        SetBucketReplicationStageRequest.newBuilder()
            .setBucketReplicationArgs(bucketReplicationArgs.toProtobuf())
            .setExpectedReplicationStage(currentStage.toProto())
            .setNewReplicationStage(nextStage.toProto())
            .build();

    OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.SetBucketReplicationStage)
        .setSetBucketReplicationStageRequest(request)
        .setClientId(clientId.toString())
        .build();

    OMResponse omResponse = submitRequest(ozoneManager, omRequest, clientId, callId);
    if (omResponse == null) {
      throw new OMException("No response for updating the bucket replication stage from " + currentStage + " to " +
          nextStage + " for bucket replication args " + bucketReplicationArgs, failResultCodes);
    }

    if (omResponse.getSuccess()) {
      LOG.info("Successfully updated the bucket replication stage from {} to {} for bucket replication args {}",
          currentStage, nextStage, bucketReplicationArgs);
    } else {
      throw new OMException("Failed updating the bucket replication stage from " + currentStage + " to " +
          nextStage + " for bucket replication args " + bucketReplicationArgs, failResultCodes);
    }
  }

  public static <T> T waitFor(CheckedSupplier<T, Exception> check, Supplier<Long> checkEveryMillis,
      Supplier<Long> waitForMillis, String timeoutMessage) throws Exception {
    Objects.requireNonNull(check, "Input supplier interface should be initialized");
    Preconditions.checkArgument(waitForMillis.get() >= checkEveryMillis.get(),
        "Total wait time should be greater than check interval time");

    long st = Time.monotonicNow();
    T result = check.get();

    while (result == null && (Time.monotonicNow() - st < waitForMillis.get())) {
      Thread.sleep(checkEveryMillis.get());
      result = check.get();
    }

    if (result == null) {
      throw new TimeoutException(timeoutMessage);
    }
    return result;
  }

  /**
   * Clear and throw an InterruptedException if the current thread is interrupted.
   */
  public static void throwExceptionIfThreadInterrupted(String message) throws InterruptedException {
    if (Thread.interrupted()) {
      throw new InterruptedException(message);
    }
  }

  // TODO(BR): Deduplicate this with the method in BucketReplicationService
  public static void updateBucketReplicationStatus(
      OzoneManager ozoneManager,
      ClientId clientId,
      long callId,
      OmBucketReplicationInfo omBucketReplicationInfo,
      BucketReplicationStatus newReplicationStatus) throws OMException {
    BucketReplicationArgs bucketReplicationArgs = BucketReplicationArgs.newBuilder()
        .setVolumeName(omBucketReplicationInfo.getVolumeName())
        .setBucketName(omBucketReplicationInfo.getBucketName())
        .setTargetServiceId(omBucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
        .build();
    SetBucketReplicationStatusRequest request =
        SetBucketReplicationStatusRequest.newBuilder()
            .setBucketReplicationArgs(bucketReplicationArgs)
            .setExpectedReplicationStatus(omBucketReplicationInfo.getBucketReplicationStatus().toProto())
            .setNewReplicationStatus(newReplicationStatus.toProto())
            .setModificationTime(Time.now())
            .build();

    OMRequest omRequest = OMRequest.newBuilder()
        .setCmdType(Type.SetBucketReplicationStatus)
        .setSetBucketReplicationStatusRequest(request)
        .setClientId(clientId.toString())
        .build();

    try {
      OMResponse omResponse = OzoneManagerRatisUtils.submitRequest(ozoneManager, omRequest, clientId, callId);
      if (omResponse == null) {
        throw new OMException("No response for request to update bucket replication " + bucketReplicationArgs +
            " status from " + omBucketReplicationInfo.getBucketReplicationStatus() + " to " + newReplicationStatus,
            ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
      }
      if (omResponse.getSuccess()) {
        LOG.info("Successfully updated the bucket replication status from {} to {} for bucket replication args {}",
            omBucketReplicationInfo.getBucketReplicationStatus(), newReplicationStatus, bucketReplicationArgs);
      } else {
        throw new OMException("Failed update bucket replication " + bucketReplicationArgs + " from " +
            omBucketReplicationInfo.getBucketReplicationStatus() + " to " + newReplicationStatus +
            " with error message " + omResponse.getMessage(), ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
      }
    } catch (ServiceException e) {
      throw new OMException("Failed update bucket replication " + bucketReplicationArgs + " from " +
          omBucketReplicationInfo.getBucketReplicationStatus() + " to " + newReplicationStatus + ": " +
          e.getMessage(), ResultCodes.REPLICATION_TASK_UPDATE_FAILS);
    }
  }

  public static boolean hasOutstandingTasks(BucketReplicationManager bucketReplicationManager,
      String bucketReplicationId, BucketReplicationStage bucketReplicationStage, Set<TaskStatus> statuses)
      throws IOException {
    Objects.requireNonNull(bucketReplicationManager);
    Objects.requireNonNull(bucketReplicationId);
    Objects.requireNonNull(statuses);

    for (TaskStatus status : statuses) {
      int taskCount = 0;
      switch (bucketReplicationStage) {
      case BATCH_REPLICATION:
        taskCount = bucketReplicationManager.listBatchReplicationTasks(
            bucketReplicationId, status.name(), 1).size();
        break;
      case INCREMENTAL_REPLICATION:
        taskCount = bucketReplicationManager.listIncrementalReplicationTasks(
            bucketReplicationId, status.name(), 1).size();
        break;
      case LIVE_REPLICATION:
      default:
        LOG.warn("The bucket replication stage {} has not been supported, return false", bucketReplicationStage);
        return false;
      }
      if (taskCount != 0) {
        return true;
      }
    }
    return false;
  }
}
