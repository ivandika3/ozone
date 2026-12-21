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

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BUCKET_REPLICATION_SERVICE_INTERVAL;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BUCKET_REPLICATION_SERVICE_INTERVAL_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BUCKET_REPLICATION_SERVICE_TIMEOUT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BUCKET_REPLICATION_SERVICE_TIMEOUT_DEFAULT;
import static org.apache.hadoop.ozone.om.lock.OzoneManagerLock.LeveledResource.BUCKET_REPLICATION_LOCK;

import com.google.common.base.Strings;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.ha.OMService;
import org.apache.hadoop.ozone.om.ha.OMServiceManager;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * All modification of the status of replication task should occur within this class.
 */
public class BucketReplicationManagerImpl implements BucketReplicationManager, OMService {
  private static final Logger LOG =
      LoggerFactory.getLogger(BucketReplicationManagerImpl.class);

  private BucketReplicationService bucketReplicationService;
  private final OzoneManager ozoneManager;

  /**
   * The instance is created once per OM and registered to the {@link OMServiceManager}. The OM metadata manager is
   * looked up from the OM on every use since it is replaced when a Ratis snapshot is installed.
   */
  public BucketReplicationManagerImpl(OzoneManager ozoneManager, OMServiceManager serviceManager) {
    serviceManager.register(this);
    this.ozoneManager = ozoneManager;
  }

  private OMMetadataManager getMetadataManager() {
    return ozoneManager.getMetadataManager();
  }

  @Override
  public synchronized void start() {
    if (bucketReplicationService == null && ozoneManager.getOMJobworkerCommandManager() != null) {
      LOG.info("Starting bucket replication service");
      OzoneConfiguration configuration = ozoneManager.getConfiguration();
      long serviceInterval = configuration.getTimeDuration(
          OZONE_OM_BUCKET_REPLICATION_SERVICE_INTERVAL,
          OZONE_OM_BUCKET_REPLICATION_SERVICE_INTERVAL_DEFAULT,
          TimeUnit.MILLISECONDS);
      long serviceTimeout = configuration.getTimeDuration(
          OZONE_OM_BUCKET_REPLICATION_SERVICE_TIMEOUT,
          OZONE_OM_BUCKET_REPLICATION_SERVICE_TIMEOUT_DEFAULT,
          TimeUnit.MILLISECONDS);
      bucketReplicationService = new BucketReplicationService(
          serviceInterval, TimeUnit.MILLISECONDS, serviceTimeout, ozoneManager, this);
      bucketReplicationService.start();
    } else if (ozoneManager.getOMJobworkerCommandManager() == null) {
      LOG.warn("Bucket replication service is not started since OM jobworker command manager is disabled");
    }
  }

  @Override
  public synchronized void stop() {
    if (bucketReplicationService != null) {
      LOG.info("Stopping bucket replication service");
      bucketReplicationService.shutdown();
      bucketReplicationService = null;
    }
  }

  /////////////////////////////////////////////////
  /// User operations
  /////////////////////////////////////////////////

  @Override
  public List<OmBucketReplicationInfo> listBucketReplications(String volumeName, String bucketName,
      String prevKey, String prefix, int maxKeys) throws IOException {
    if (Strings.isNullOrEmpty(volumeName)) {
      throw new OMException("Volume name is required.", ResultCodes.VOLUME_NOT_FOUND);
    }

    if (Strings.isNullOrEmpty(bucketName)) {
      throw new OMException("Bucket name is required.", ResultCodes.BUCKET_NOT_FOUND);
    }
    return getMetadataManager().listBucketReplications(volumeName, bucketName, prevKey, prefix, maxKeys);
  }

  @Override
  public OmBucketReplicationInfo getBucketReplication(String volumeName, String bucketName,
      String targetOmServiceId, String targetVolumeName, String targetBucketName) throws IOException {
    Objects.requireNonNull(volumeName);
    Objects.requireNonNull(bucketName);
    Objects.requireNonNull(targetOmServiceId);
    Objects.requireNonNull(targetVolumeName);
    Objects.requireNonNull(targetBucketName);
    OMMetadataManager metadataManager = getMetadataManager();
    metadataManager.getLock().acquireReadLock(BUCKET_REPLICATION_LOCK,
        volumeName, bucketName, targetOmServiceId, targetVolumeName, targetBucketName);
    try {
      String bucketReplicationKey = metadataManager.getBucketReplicationKey(
          volumeName, bucketName, targetOmServiceId, targetVolumeName, targetBucketName);
      OmBucketReplicationInfo bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable()
          .get(bucketReplicationKey);
      if (bucketReplicationInfo == null) {
        throw new OMException("Bucket replication does not exist", ResultCodes.BUCKET_REPLICATION_NOT_FOUND);
      }
      return bucketReplicationInfo;
    } catch (IOException ex) {
      if (!(ex instanceof OMException)) {
        LOG.error("Exception while getting bucket replication info for " +
            "source volume {}, source bucket {}, target service ID {}, target volume {}, " +
            "target bucket {}", volumeName, bucketName, targetOmServiceId,
            targetVolumeName, targetBucketName, ex);
      }
      throw ex;
    } finally {
      metadataManager.getLock().releaseReadLock(BUCKET_REPLICATION_LOCK,
          volumeName, bucketName, targetOmServiceId, targetVolumeName, targetBucketName);
    }
  }

  @Override
  public List<OmBatchReplicationTask> listBatchReplicationTasks(String bucketReplicationId,
      String commandStatus, int count) throws IOException {
    return getMetadataManager().listBatchReplicationTasks(bucketReplicationId, commandStatus, count);
  }

  @Override
  public List<OmIncrementalReplicationTask> listIncrementalReplicationTasks(String bucketReplicationId,
      String commandStatus, int count) throws IOException {
    return getMetadataManager().listIncrementalReplicationTasks(bucketReplicationId, commandStatus, count);
  }

  @Override
  public synchronized BucketReplicationService getBucketReplicationService() {
    return bucketReplicationService;
  }

  /////////////////////////////////////////////////
  /// OM service event handlers
  /////////////////////////////////////////////////

  @Override
  public void notifyStatusChanged() {

    // TODO(BR): If it's not a leader, stop the current thread that is running
    //  WARN: Don't block here
  }

  @Override
  public boolean shouldRun() {
    // TODO(BR): Use this if needed
    return true;
  }

  @Override
  public String getServiceName() {
    return BucketReplicationManager.class.getSimpleName();
  }
}
