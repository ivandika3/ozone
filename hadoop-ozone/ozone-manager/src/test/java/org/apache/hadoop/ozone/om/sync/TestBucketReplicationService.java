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

import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_BUCKET_REPLICATION_SERVICE_INTERVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.UniqueId;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneAcl.AclScope;
import org.apache.hadoop.ozone.conf.OMJobworkerConfiguration;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmTestManagers;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmInitialBatchReplicationInstance;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.OzoneTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test class for {@link BucketReplicationService}.
 */
@Timeout(150)
public class TestBucketReplicationService extends OzoneTestBase {
  private static final String TEST_SNAPSHOT_NAME = "test-snapshot";
  private static final int SERVICE_INTERVAL = 20;
  private static final int WAIT_TIME = (int) Duration.ofSeconds(10).toMillis();

  @TempDir
  private static File testDir;
  private static OzoneManager ozoneManager;
  private static OMMetadataManager metadataManager;
  private static BucketReplicationManager bucketReplicationManager;

  private final AtomicLong transactionLogIndex = new AtomicLong();
  private OmBucketReplicationInfo baseBucketReplicationInfo;
  private OmInitialBatchReplicationInstance baseInitialBatchReplicationInstance;
  private String bucketReplicationKey;
  private String targetVolume;
  private String targetBucket;

  @BeforeAll
  public static void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setTimeDuration(OZONE_OM_BUCKET_REPLICATION_SERVICE_INTERVAL, SERVICE_INTERVAL, TimeUnit.MILLISECONDS);
    // The bucket replication service only runs when the jobworker service is enabled
    conf.setBoolean("ozone.om.jobworker.service.enabled", true);
    conf.setInt(OMJobworkerConfiguration.getGrpcPortKey(), 0);
    System.setProperty(DBConfigFromFile.CONFIG_DIR, OM_KEY_PREFIX);
    ServerUtils.setOzoneMetaDirPath(conf, testDir.toString());
    OmTestManagers omTestManagers = new OmTestManagers(conf);
    ozoneManager = omTestManagers.getOzoneManager();
    metadataManager = omTestManagers.getMetadataManager();
    bucketReplicationManager = ozoneManager.getBucketReplicationManager();
  }

  @AfterAll
  public static void cleanup() throws Exception {
    if (ozoneManager.stop()) {
      ozoneManager.join();
    }
  }

  @BeforeEach
  public void beforeEach() throws Exception {
    String sourceVolume = getTestName().toLowerCase() + "-source-volume";
    String sourceBucket = getTestName().toLowerCase() + "-source-bucket";
    targetVolume = getTestName().toLowerCase() + "-target-volume";
    targetBucket = getTestName().toLowerCase() + "-target-bucket";

    OMRequestTestUtils.addVolumeAndBucketToDB(sourceVolume, sourceBucket, metadataManager);
    OMRequestTestUtils.addVolumeAndBucketToDB(targetVolume, targetBucket, metadataManager);

    baseInitialBatchReplicationInstance = OmInitialBatchReplicationInstance.newBuilder()
        .setSnapshotName(TEST_SNAPSHOT_NAME)
        .build();

    final long trxLogIndex = transactionLogIndex.getAndIncrement();
    baseBucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setVolumeName(sourceVolume)
        .setBucketName(sourceBucket)
        // Setting the target service as the source service to ensure the OzoneClientProvider will not block
        .setTargetServiceId(ozoneManager.getOMServiceId())
        .setTargetVolumeName(targetVolume)
        .setTargetBucketName(targetBucket)
        .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
        .setInitialBatchReplicationInstance(baseInitialBatchReplicationInstance)
        .setCreationTime(Time.now())
        .setModificationTime(Time.now())
        .setObjectID(trxLogIndex)
        .setUpdateID(trxLogIndex)
        .build();

    bucketReplicationKey = getBucketReplicationKey(baseBucketReplicationInfo);
  }

  @Test
  void testStartingBucketReplication() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    // Create some keys to the source bucket
    for (int i = 1; i <= 5; i++) {
      OMRequestTestUtils.addKeyToTable(false,
          baseBucketReplicationInfo.getVolumeName(), baseBucketReplicationInfo.getBucketName(),
          "sourceKey-" + i, 1000L, RatisReplicationConfig.getInstance(ONE), metadataManager);
    }

    initializeBucketReplication(BucketReplicationStatus.STARTING);
    resumeServiceAndWait(bucketReplicationService);

    OmBucketReplicationInfo bucketReplicationInfo =
        metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.RUNNING, bucketReplicationInfo.getBucketReplicationStatus());
  }

  @Test
  void testStartingWithSameBucket() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    OmBucketReplicationInfo bucketReplicationInfoWithSameBucket =
        baseBucketReplicationInfo.toBuilder()
            .setBucketReplicationStatus(BucketReplicationStatus.STARTING)
            .setInitialBatchReplicationInstance(null)
            .setTargetServiceId(ozoneManager.getOMServiceId())
            .setTargetVolumeName(baseBucketReplicationInfo.getVolumeName())
            .setTargetBucketName(baseBucketReplicationInfo.getBucketName())
            .build();
    String bucketReplicationKeyWithSameBucket = addBucketReplicationToCache(bucketReplicationInfoWithSameBucket);

    resumeServiceAndWait(bucketReplicationService);

    assertFailingOrFailed(bucketReplicationKeyWithSameBucket);
  }

  @Test
  void testStartingWithDanglingTargetBucket() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    String targetLinkBucket = getTestName().toLowerCase() + "link-target-bucket";

    // Create linked bucket
    OMRequestTestUtils.addBucketToDB(metadataManager,
        OmBucketInfo.newBuilder()
            .setVolumeName(targetVolume)
            .setBucketName(targetLinkBucket)
            .setSourceVolume(targetVolume)
            .setSourceBucket(targetBucket));

    OmBucketReplicationInfo bucketReplicationInfoOnDanglingBucket =
        baseBucketReplicationInfo.toBuilder()
            .setBucketReplicationStatus(BucketReplicationStatus.STARTING)
            .setInitialBatchReplicationInstance(null)
            .setTargetBucketName(targetLinkBucket)
            .build();
    String bucketReplicationKeyOnDanglingBucket = addBucketReplicationToCache(bucketReplicationInfoOnDanglingBucket);

    // Delete the source of the target linked bucket making it dangling
    metadataManager.getBucketTable().addCacheEntry(
        new CacheKey<>(metadataManager.getBucketKey(targetVolume, targetBucket)),
        CacheValue.get(transactionLogIndex.getAndIncrement()));

    resumeServiceAndWait(bucketReplicationService);

    assertFailingOrFailed(bucketReplicationKeyOnDanglingBucket);
  }

  @Test
  void testStartingWithTargetBucketNotEmpty() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    initializeBucketReplication(BucketReplicationStatus.STARTING);

    // Create some keys in the target bucket
    for (int i = 1; i <= 5; i++) {
      OMRequestTestUtils.addKeyToTable(false, targetVolume, targetBucket, "targetKey-" + i,
          1000L, RatisReplicationConfig.getInstance(ONE), metadataManager);
    }

    resumeServiceAndWait(bucketReplicationService);

    assertFailingOrFailed(bucketReplicationKey);
  }

  @Test
  void testStartingWithTargetBucketNotEnoughQuota() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    initializeBucketReplication(BucketReplicationStatus.STARTING);

    OmBucketInfo targetBucketInfo = ozoneManager.getBucketInfo(targetVolume, targetBucket);
    targetBucketInfo = targetBucketInfo.toBuilder().setQuotaInBytes(1024).setQuotaInNamespace(10).build();
    OMRequestTestUtils.addBucketToOM(metadataManager, targetBucketInfo);

    resumeServiceAndWait(bucketReplicationService);

    assertFailingOrFailed(bucketReplicationKey);
  }

  @Test
  void testStartingWithTargetWritableByNonAdmin() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    initializeBucketReplication(BucketReplicationStatus.STARTING);

    OmBucketInfo targetBucketInfo = ozoneManager.getBucketInfo(targetVolume, targetBucket);
    targetBucketInfo = targetBucketInfo.toBuilder()
        .addAcl(OzoneAcl.of(ACLIdentityType.USER, "someUser", AclScope.ACCESS, ACLType.WRITE))
        .build();
    OMRequestTestUtils.addBucketToOM(metadataManager, targetBucketInfo);

    resumeServiceAndWait(bucketReplicationService);

    assertFailingOrFailed(bucketReplicationKey);
  }

  @Test
  void testStartingWithBucketLayoutMismatch() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    initializeBucketReplication(BucketReplicationStatus.STARTING);

    OmBucketInfo targetBucketInfo = ozoneManager.getBucketInfo(targetVolume, targetBucket);
    targetBucketInfo = targetBucketInfo.toBuilder().setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED).build();
    OMRequestTestUtils.addBucketToOM(metadataManager, targetBucketInfo);

    resumeServiceAndWait(bucketReplicationService);

    assertFailingOrFailed(bucketReplicationKey);
  }

  @Test
  void testRunningBucketReplication() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    OmBucketReplicationInfo bucketReplicationInfo = initializeBucketReplication(BucketReplicationStatus.RUNNING);

    // Try to stop the coordinator, this should be restarted
    BucketReplicationCoordinator coordinator = new BucketReplicationCoordinatorStub();
    coordinator.stop();
    assertFalse(coordinator.isReplicationTaskRunning());

    bucketReplicationService.getCoordinatorMap().put(bucketReplicationInfo.getId(), coordinator);

    resumeServiceAndWait(bucketReplicationService);

    assertTrue(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));
    // Running will restart the bucket replication task if it was stopped (e.g. due to leader step down)
    assertTrue(coordinator.isReplicationTaskRunning());

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.RUNNING, bucketReplicationInfo.getBucketReplicationStatus());

    suspendService();

    // Now remove the coordinator
    bucketReplicationService.getCoordinatorMap().remove(bucketReplicationInfo.getId());
    assertFalse(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));

    resumeServiceAndWait(bucketReplicationService);

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.RUNNING, bucketReplicationInfo.getBucketReplicationStatus());
    assertTrue(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));
  }

  @Test
  void testStoppingBucketReplication() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    OmBucketReplicationInfo bucketReplicationInfo = initializeBucketReplication(BucketReplicationStatus.STOPPING);
    long executingTaskId = addTaskToDB(bucketReplicationInfo, TaskStatus.EXECUTING.name());

    // Use a stub to prevent flakiness due to bucket replication stage transition
    BucketReplicationCoordinator coordinator = new BucketReplicationCoordinatorStub();
    assertTrue(coordinator.isReplicationTaskRunning());

    bucketReplicationService.getCoordinatorMap().put(bucketReplicationInfo.getId(), coordinator);

    resumeServiceAndWait(bucketReplicationService);

    assertFalse(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));
    assertFalse(coordinator.isReplicationTaskRunning());

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    // The bucket replication is still at STOPPING since there are still outstanding EXECUTING tasks
    assertEquals(BucketReplicationStatus.STOPPING, bucketReplicationInfo.getBucketReplicationStatus());

    suspendService();

    // Now remove the task
    removeTaskFromDB(bucketReplicationInfo, TaskStatus.EXECUTING.name(), executingTaskId);

    resumeServiceAndWait(bucketReplicationService);

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.STOPPED, bucketReplicationInfo.getBucketReplicationStatus());
  }

  @Test
  void testStoppedBucketReplication() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    OmBucketReplicationInfo bucketReplicationInfo = initializeBucketReplication(BucketReplicationStatus.STOPPED);

    // Use a stub to prevent flakiness due to bucket replication stage transition
    BucketReplicationCoordinator coordinator = new BucketReplicationCoordinatorStub();
    assertTrue(coordinator.isReplicationTaskRunning());

    bucketReplicationService.getCoordinatorMap().put(bucketReplicationInfo.getId(), coordinator);

    resumeServiceAndWait(bucketReplicationService);

    assertFalse(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));
    assertFalse(coordinator.isReplicationTaskRunning());

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.STOPPED, bucketReplicationInfo.getBucketReplicationStatus());
  }

  @Test
  void testFailingBucketReplication() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    OmBucketReplicationInfo bucketReplicationInfo = initializeBucketReplication(BucketReplicationStatus.FAILING);
    long executingTaskId = addTaskToDB(bucketReplicationInfo, TaskStatus.EXECUTING.name());

    // Use a stub to prevent flakiness due to bucket replication stage transition
    BucketReplicationCoordinator coordinator = new BucketReplicationCoordinatorStub();
    assertTrue(coordinator.isReplicationTaskRunning());

    bucketReplicationService.getCoordinatorMap().put(bucketReplicationInfo.getId(), coordinator);

    resumeServiceAndWait(bucketReplicationService);

    assertFalse(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));
    assertFalse(coordinator.isReplicationTaskRunning());

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    // The bucket replication is still at FAILING since there are still outstanding EXECUTING tasks
    assertEquals(BucketReplicationStatus.FAILING, bucketReplicationInfo.getBucketReplicationStatus());

    suspendService();

    // Now remove the tasks and add a new task to the failed tasks
    removeTaskFromDB(bucketReplicationInfo, TaskStatus.EXECUTING.name(), executingTaskId);
    addTaskToDB(bucketReplicationInfo, TaskStatus.FAILED.name());

    resumeServiceAndWait(bucketReplicationService);

    // Now the bucket replication can transition to FAILED
    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.FAILED, bucketReplicationInfo.getBucketReplicationStatus());
  }

  @Test
  void testFailedBucketReplication() throws Exception {
    BucketReplicationService bucketReplicationService = suspendService();

    OmBucketReplicationInfo bucketReplicationInfo = initializeBucketReplication(BucketReplicationStatus.FAILED);

    // Use a stub to prevent flakiness due to bucket replication stage transition
    BucketReplicationCoordinator coordinator = new BucketReplicationCoordinatorStub();
    assertTrue(coordinator.isReplicationTaskRunning());

    bucketReplicationService.getCoordinatorMap().put(bucketReplicationInfo.getId(), coordinator);

    resumeServiceAndWait(bucketReplicationService);

    assertFalse(bucketReplicationService.getCoordinatorMap().containsKey(bucketReplicationInfo.getId()));
    assertFalse(coordinator.isReplicationTaskRunning());

    bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);
    assertEquals(BucketReplicationStatus.FAILED, bucketReplicationInfo.getBucketReplicationStatus());
  }

  private BucketReplicationService suspendService() throws InterruptedException {
    BucketReplicationService bucketReplicationService =
        (BucketReplicationService) bucketReplicationManager.getBucketReplicationService();
    assertNotNull(bucketReplicationService);
    bucketReplicationService.suspend();
    // wait for submitted tasks to complete
    Thread.sleep(SERVICE_INTERVAL);
    return bucketReplicationService;
  }

  private static void resumeServiceAndWait(BucketReplicationService bucketReplicationService) throws Exception {
    final long oldRunCount = bucketReplicationService.getRunCount();
    bucketReplicationService.resume();
    GenericTestUtils.waitFor(() -> bucketReplicationService.getRunCount() >= oldRunCount + 2,
        SERVICE_INTERVAL, WAIT_TIME);
  }

  private static void assertFailingOrFailed(String key) throws Exception {
    OmBucketReplicationInfo bucketReplicationInfo = metadataManager.getBucketReplicationInfoTable().get(key);
    assertNotNull(bucketReplicationInfo);
    assertTrue(bucketReplicationInfo.getBucketReplicationStatus().equals(BucketReplicationStatus.FAILING) ||
        bucketReplicationInfo.getBucketReplicationStatus().equals(BucketReplicationStatus.FAILED));
  }

  private static String getBucketReplicationKey(OmBucketReplicationInfo info) {
    return metadataManager.getBucketReplicationKey(info.getVolumeName(), info.getBucketName(),
        info.getTargetServiceId(), info.getTargetVolumeName(), info.getTargetBucketName());
  }

  private String addBucketReplicationToCache(OmBucketReplicationInfo info) {
    String key = getBucketReplicationKey(info);
    metadataManager.getBucketReplicationInfoTable().addCacheEntry(new CacheKey<>(key),
        CacheValue.get(transactionLogIndex.getAndIncrement(), info));
    return key;
  }

  private OmBucketReplicationInfo initializeBucketReplication(BucketReplicationStatus bucketReplicationStatus) {
    OmBucketReplicationInfo newBucketReplicationInfo = baseBucketReplicationInfo.toBuilder()
        .setBucketReplicationStatus(bucketReplicationStatus)
        .setInitialBatchReplicationInstance(
            bucketReplicationStatus.equals(BucketReplicationStatus.STARTING) ? null :
                baseInitialBatchReplicationInstance)
        .build();
    addBucketReplicationToCache(newBucketReplicationInfo);
    return newBucketReplicationInfo;
  }

  private static long addTaskToDB(OmBucketReplicationInfo bucketReplicationInfo, String taskStatus)
      throws Exception {
    long taskId = UniqueId.next();
    OmBucketReplicationTaskKey taskKey =
        new OmBucketReplicationTaskKey(bucketReplicationInfo.getId(), taskStatus, taskId);
    switch (bucketReplicationInfo.getBucketReplicationStage()) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask batchReplicationTask = OmBatchReplicationTask.newBuilder()
          .setTaskId(taskId)
          .setCommandId(UniqueId.next())
          .setJobworkerId(UUID.randomUUID())
          .setStartKey("")
          .setNumOfEntries(10)
          .setRetryTimes(1)
          .setModificationTime(Time.now())
          .build();
      metadataManager.getBatchReplicationTaskTable().put(taskKey, batchReplicationTask);
      assertTrue(metadataManager.getBatchReplicationTaskTable().isExist(taskKey));
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask incrementalReplicationTask = OmIncrementalReplicationTask.newBuilder()
          .setTaskId(taskId)
          .setCommandId(UniqueId.next())
          .setJobworkerId(UUID.randomUUID())
          .setDiffToken("")
          .setNumOfEntries(10)
          .setRetryTimes(1)
          .setModificationTime(Time.now())
          .build();
      metadataManager.getIncrementalReplicationTaskTable().put(taskKey, incrementalReplicationTask);
      assertTrue(metadataManager.getIncrementalReplicationTaskTable().isExist(taskKey));
      break;
    case LIVE_REPLICATION:
    default:
      fail("The replication stage" + bucketReplicationInfo.getBucketReplicationStage() + " is not supported yet");
    }
    return taskId;
  }

  private static void removeTaskFromDB(OmBucketReplicationInfo bucketReplicationInfo, String taskStatus,
      long taskId) throws Exception {
    OmBucketReplicationTaskKey taskKey =
        new OmBucketReplicationTaskKey(bucketReplicationInfo.getId(), taskStatus, taskId);
    switch (bucketReplicationInfo.getBucketReplicationStage()) {
    case BATCH_REPLICATION:
      metadataManager.getBatchReplicationTaskTable().delete(taskKey);
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(taskKey));
      break;
    case INCREMENTAL_REPLICATION:
      metadataManager.getIncrementalReplicationTaskTable().delete(taskKey);
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(taskKey));
      break;
    case LIVE_REPLICATION:
    default:
      fail("The replication stage" + bucketReplicationInfo.getBucketReplicationStage() + " is not supported yet");
    }
  }
}
