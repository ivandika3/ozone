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

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.hdds.HddsIdFactory;
import org.apache.hadoop.hdds.client.StandaloneReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.JobworkerDetails;
import org.apache.hadoop.hdds.protocol.MockJobworkerDetails;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BucketReplicationTaskResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandExecutionResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandResultCode;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandStatus;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandStatus.Status;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto.Type;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.conf.OMJobworkerConfiguration;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.IncrementalReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.OMJobworkerCommand;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmTestManagers;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationInstance;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmKeyArgs;
import org.apache.hadoop.ozone.om.helpers.OpenKeySession;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo.SnapshotStatus;
import org.apache.hadoop.ozone.om.jobworker.command.OMJobworkerCommandManager;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerNodeManager;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.OzoneTestBase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test class for {@link IncrementalReplicationTaskImpl}.
 */
@Timeout(180)
public class TestIncrementalReplicationTaskImpl extends OzoneTestBase {
  private static final String TARGET_OM_SERVICE_ID = "target-service";
  private static final int INITIAL_KEY_COUNT = 10;
  private static final int INCREMENTAL_KEY_COUNT = 20;
  private static final int SPLIT_MAX_ENTRIES = 5;
  private static final int MAX_RETRY_COUNT = 3;
  private static final int SNAPSHOT_LIST_CACHE_SIZE = 2;
  private static final long INTERVAL_MS = 100;
  private static final long DELAY_MS = 100;
  private static final long TASK_EXPIRE_MS = 600_000;
  private static final int MAX_EXECUTING_TASKS_COUNT = 10;
  private static final int NUM_OF_JOBWORKERS = 3;
  private static final long SNAPDIFF_CHECK_INTERVAL_MS = 1000;
  private static final long SNAPDIFF_CHECK_TIMEOUT_MS = 30_000;

  @TempDir
  private File testDir;

  private OzoneManager ozoneManager;
  private OMMetadataManager metadataManager;
  private BucketReplicationManager bucketReplicationManager;
  private JobworkerNodeManager jobworkerNodeManager;
  private OMJobworkerCommandManager commandManager;
  private OmBucketReplicationArgs bucketReplicationArgs;
  private IncrementalReplicationTaskImpl incrementalReplicationTask;
  private OzoneManagerProtocol writeClient;
  private List<JobworkerDetails> jobworkers;
  private String baseSnapshotName;

  @BeforeEach
  public void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    // The jobworker command manager is only created when the jobworker service is enabled
    conf.setBoolean("ozone.om.jobworker.service.enabled", true);
    conf.setInt(OMJobworkerConfiguration.getGrpcPortKey(), 0);
    conf.setTimeDuration(OZONE_OM_SNAPSHOT_DIFF_JOB_DEFAULT_WAIT_TIME, SNAPDIFF_CHECK_INTERVAL_MS,
        TimeUnit.MILLISECONDS);

    BucketReplicationConfiguration bucketReplicationConfiguration =
        conf.getObject(BucketReplicationConfiguration.class);
    bucketReplicationConfiguration.setIncrementalReplicationMaxRetryCount(MAX_RETRY_COUNT);
    bucketReplicationConfiguration.setIncrementalReplicationSnapdiffPageSize(SPLIT_MAX_ENTRIES);
    bucketReplicationConfiguration.setIncrementalReplicationSnapshotListCacheSize(SNAPSHOT_LIST_CACHE_SIZE);
    bucketReplicationConfiguration.setIncrementalReplicationIntervalMs(INTERVAL_MS);
    bucketReplicationConfiguration.setIncrementalReplicationNextDelayMs(DELAY_MS);
    bucketReplicationConfiguration.setIncrementalReplicationSnapdiffCheckIntervalMs(SNAPDIFF_CHECK_INTERVAL_MS);
    bucketReplicationConfiguration.setIncrementalReplicationSnapdiffCheckTimeoutMs(SNAPDIFF_CHECK_TIMEOUT_MS);
    bucketReplicationConfiguration.setIncrementalReplicationTaskExpireMs(TASK_EXPIRE_MS);
    bucketReplicationConfiguration.setIncrementalReplicationMaxExecutingTasksCount(MAX_EXECUTING_TASKS_COUNT);
    conf.setFromObject(bucketReplicationConfiguration);

    System.setProperty(DBConfigFromFile.CONFIG_DIR, "/");
    ServerUtils.setOzoneMetaDirPath(conf, testDir.toString());

    OmTestManagers omTestManagers = new OmTestManagers(conf);
    ozoneManager = omTestManagers.getOzoneManager();
    metadataManager = omTestManagers.getMetadataManager();
    bucketReplicationManager = ozoneManager.getBucketReplicationManager();
    // The test drives the replication task directly
    ((BucketReplicationService) bucketReplicationManager.getBucketReplicationService()).suspend();
    jobworkerNodeManager = ozoneManager.getJobworkerNodemanager();
    commandManager = ozoneManager.getOMJobworkerCommandManager();
    jobworkers = new ArrayList<>();
    writeClient = omTestManagers.getWriteClient();

    for (int i = 0; i < NUM_OF_JOBWORKERS; i++) {
      JobworkerDetails mockJobworkerDetails = MockJobworkerDetails.createJobworkerDetails(
          UUID.randomUUID().toString());
      jobworkerNodeManager.registerJobworker(mockJobworkerDetails);
      jobworkers.add(mockJobworkerDetails);
    }

    String sourceVolume = getTestName().toLowerCase() + "-source-volume";
    String sourceBucket = getTestName().toLowerCase() + "-source-bucket";
    String targetVolume = getTestName().toLowerCase() + "-target-volume";
    String targetBucket = getTestName().toLowerCase() + "-target-bucket";

    bucketReplicationArgs = OmBucketReplicationArgs.newBuilder()
        .setVolumeName(sourceVolume)
        .setBucketName(sourceBucket)
        .setTargetServiceId(TARGET_OM_SERVICE_ID)
        .setTargetVolumeName(targetVolume)
        .setTargetBucketName(targetBucket)
        .build();
    baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName());

    OMRequestTestUtils.addVolumeAndBucketToDB(sourceVolume, sourceBucket, metadataManager);

    // Keep the synthetic update ID below the Ratis index
    final long trxLogIndex = 1;
    OmBucketReplicationInfo omBucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(BucketReplicationStage.INCREMENTAL_REPLICATION)
        .setCreationTime(Time.now())
        .setModificationTime(Time.now())
        .setObjectID(trxLogIndex)
        .setUpdateID(trxLogIndex)
        .build();

    String bucketReplicationKey = metadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(),
        bucketReplicationArgs.getTargetBucketName());

    metadataManager.getBucketReplicationInfoTable()
        .addCacheEntry(new CacheKey<>(bucketReplicationKey),
            CacheValue.get(trxLogIndex, omBucketReplicationInfo));

    incrementalReplicationTask = new IncrementalReplicationTaskImpl(bucketReplicationArgs, ozoneManager,
        bucketReplicationManager);
  }

  @AfterEach
  public void cleanup() throws Exception {
    if (ozoneManager != null && ozoneManager.stop()) {
      ozoneManager.join();
    }
  }

  @Test
  void testPreExecute() throws Exception {
    setupInitialAndIncrementalKeys();

    incrementalReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    OmIncrementalReplicationInstance incrementalReplicationInstance =
        bucketReplicationInfo.getIncrementalReplicationInstance();
    assertNotNull(incrementalReplicationInstance);

    assertEquals(baseSnapshotName, incrementalReplicationInstance.getFromSnapshot());
    SnapshotInfo fromSnapshot = ozoneManager.getSnapshotInfo(bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(), baseSnapshotName);
    assertEquals(SnapshotStatus.SNAPSHOT_ACTIVE, fromSnapshot.getSnapshotStatus());

    assertNotEquals(baseSnapshotName, incrementalReplicationInstance.getToSnapshot());
    assertThat(incrementalReplicationInstance.getToSnapshot()).startsWith(baseSnapshotName);
    SnapshotInfo toSnapshot = ozoneManager.getSnapshotInfo(bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(), incrementalReplicationInstance.getToSnapshot());
    assertEquals(SnapshotStatus.SNAPSHOT_ACTIVE, toSnapshot.getSnapshotStatus());

    List<OmIncrementalReplicationTask> pendingTasks = listTasks(bucketReplicationInfo, TaskStatus.PENDING);
    int currentKeyCount = 0;
    assertEquals(INCREMENTAL_KEY_COUNT / SPLIT_MAX_ENTRIES, pendingTasks.size());
    for (OmIncrementalReplicationTask pendingTask : pendingTasks) {
      // PreExecute won't set jobworker ID
      assertNull(pendingTask.getJobworkerId());
      assertEquals(SPLIT_MAX_ENTRIES, pendingTask.getNumOfEntries());
      assertEquals(0, pendingTask.getRetryTimes());
      currentKeyCount += pendingTask.getNumOfEntries();
    }
    assertEquals(INCREMENTAL_KEY_COUNT, currentKeyCount);
    // Each task corresponds to a different snapdiff page
    assertEquals(pendingTasks.size(),
        pendingTasks.stream().map(OmIncrementalReplicationTask::getDiffToken).distinct().count());

    // Run preExecute again, this time it will be ignored since preExecute was already run
    incrementalReplicationTask.preExecute();
    assertEquals(pendingTasks.size(), listTasks(bucketReplicationInfo, TaskStatus.PENDING).size());
  }

  @Test
  void testPreExecuteWithNoSnapshot() {
    OMException omException = assertThrows(OMException.class, () -> incrementalReplicationTask.preExecute());
    assertEquals(ResultCodes.INCREMENTAL_REPLICATION_FAILS, omException.getResult());
  }

  @Test
  void testPreExecuteWithDeletedSnapshot() throws Exception {
    for (int i = 1; i <= INITIAL_KEY_COUNT; i++) {
      createAndCommitKey(getTestName().toLowerCase() + "-key" + i);
    }
    writeClient.createSnapshot(bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        baseSnapshotName);
    writeClient.deleteSnapshot(bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        baseSnapshotName);

    OMException omException = assertThrows(OMException.class, () -> incrementalReplicationTask.preExecute());
    assertEquals(ResultCodes.INCREMENTAL_REPLICATION_FAILS, omException.getResult());
  }

  @Test
  void testPreExecuteWithTooManySnapshots() throws Exception {
    for (int i = 0; i < 3; i++) {
      createAndCommitKey(getTestName().toLowerCase() + "-key" + i);
      writeClient.createSnapshot(bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
          i == 0 ? baseSnapshotName : baseSnapshotName + "-" + i);
    }

    OMException omException = assertThrows(OMException.class, () -> incrementalReplicationTask.preExecute());
    assertEquals(ResultCodes.INCREMENTAL_REPLICATION_FAILS, omException.getResult());
    assertNull(bucketReplicationManager.getBucketReplication(bucketReplicationArgs)
        .getIncrementalReplicationInstance());
  }

  @Test
  void testExecute() throws Exception {
    setupInitialAndIncrementalKeys();

    incrementalReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    OmIncrementalReplicationInstance incrementalReplicationInstance =
        bucketReplicationInfo.getIncrementalReplicationInstance();
    assertNotNull(incrementalReplicationInstance);

    // Asynchronously execute
    AtomicReference<Exception> executeException = new AtomicReference<>();
    Thread executeThread = new Thread(() -> {
      try {
        incrementalReplicationTask.execute();
      } catch (Exception e) {
        executeException.set(e);
      }
    });
    executeThread.start();

    // Check that all the expected commands are now part of the EXECUTING
    int expectedTaskCount = INCREMENTAL_KEY_COUNT / SPLIT_MAX_ENTRIES;
    GenericTestUtils.waitFor(() -> {
      try {
        return listTasks(bucketReplicationInfo, TaskStatus.EXECUTING).size() == expectedTaskCount &&
            listTasks(bucketReplicationInfo, TaskStatus.PENDING).isEmpty();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }, (int) INTERVAL_MS, 10_000);

    // Check that the tasks are sent to the jobworker
    List<OMJobworkerCommand> allCommands = new ArrayList<>();
    for (JobworkerDetails jobworker : jobworkers) {
      List<OMJobworkerCommand> commands = jobworkerNodeManager.pollJobworkerCommand(jobworker.getUuid());
      allCommands.addAll(commands);

      for (OMJobworkerCommand command : commands) {
        BucketReplicationTaskCommand taskCommand = (BucketReplicationTaskCommand) command;
        CommandStatus commandStatus = createCommandStatus(taskCommand.getTaskId(), command.getId(),
            bucketReplicationInfo.getId(), taskCommand.getBucketReplicationStage(),
            taskCommand.getIncrementalReplicationTaskCommand().getPageSize());
        commandManager.processStatusUpdate(jobworker, commandStatus);
      }
    }
    assertEquals(expectedTaskCount, allCommands.size());

    // Execute thread should detect that there are no outstanding commands and terminate
    executeThread.join();
    assertNull(executeException.get());

    // Check that all tasks are removed
    assertTrue(metadataManager.getIncrementalReplicationTaskTable().isEmpty());

    incrementalReplicationTask.postExecute();

    // Check that the fromSnapshot has been deleted and toSnapshot is preserved
    SnapshotInfo fromSnapshot = ozoneManager.getSnapshotInfo(bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(), incrementalReplicationInstance.getFromSnapshot());
    assertEquals(SnapshotStatus.SNAPSHOT_DELETED, fromSnapshot.getSnapshotStatus());
    SnapshotInfo toSnapshot = ozoneManager.getSnapshotInfo(bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(), incrementalReplicationInstance.getToSnapshot());
    assertEquals(SnapshotStatus.SNAPSHOT_ACTIVE, toSnapshot.getSnapshotStatus());

    // The bucket replication stays in the incremental replication stage
    OmBucketReplicationInfo postExecuteBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStage.INCREMENTAL_REPLICATION,
        postExecuteBucketReplicationInfo.getBucketReplicationStage());
    assertNull(postExecuteBucketReplicationInfo.getIncrementalReplicationInstance());
  }

  @Test
  void testExecuteWithExpiredTasks() throws Exception {
    setupInitialAndIncrementalKeys();
    incrementalReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotNull(bucketReplicationInfo.getIncrementalReplicationInstance());

    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    int expectedCommandCount = INCREMENTAL_KEY_COUNT / SPLIT_MAX_ENTRIES;
    List<OmIncrementalReplicationTask> executingTasks = listTasks(bucketReplicationInfo, TaskStatus.EXECUTING);
    assertEquals(expectedCommandCount, executingTasks.size());
    assertTrue(listTasks(bucketReplicationInfo, TaskStatus.PENDING).isEmpty());

    // Drain the first set of commands
    assertEquals(expectedCommandCount, pollAllCommands().size());

    // Pick one of the executing tasks to "expire" (i.e. modificationTime will be set to expired time)
    OmIncrementalReplicationTask taskToExpire = executingTasks.get(0);
    long expiredTime = Time.now() - TASK_EXPIRE_MS - 10000;
    OmIncrementalReplicationTask expiredTask = taskToExpire.toBuilder()
        .setModificationTime(expiredTime)
        .build();
    OmBucketReplicationTaskKey executingExpiredKey = new OmBucketReplicationTaskKey(
        bucketReplicationInfo.getId(), TaskStatus.EXECUTING.name(), taskToExpire.getTaskId());
    metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(new CacheKey<>(executingExpiredKey),
        CacheValue.get(2, expiredTask));
    metadataManager.getIncrementalReplicationTaskTable().put(executingExpiredKey, expiredTask);

    // The EXECUTING task should be requeued to the PENDING tasks and put back to the EXECUTING tasks, but
    // with different command ID (since it is resent)
    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    // Check that only the requeued command is sent to the jobworker
    assertEquals(1, pollAllCommands().size());
    assertFalse(commandManager.isCommandInFlight(Type.bucketReplicationTaskCommand, taskToExpire.getCommandId()));

    OmIncrementalReplicationTask retriedTask =
        metadataManager.getIncrementalReplicationTaskTable().get(executingExpiredKey);
    assertNotNull(retriedTask);
    assertNotEquals(taskToExpire.getCommandId(), retriedTask.getCommandId());
    assertEquals(taskToExpire.getTaskId(), retriedTask.getTaskId());
    assertTrue(commandManager.isCommandInFlight(Type.bucketReplicationTaskCommand, retriedTask.getCommandId()));
  }

  /**
   * A new OM leader starts without any in-flight commands, so the persisted EXECUTING tasks would never get
   * a command status. Ensure that they are re-issued instead of being stuck until they expire.
   */
  @Test
  void testExecuteAfterLeaderChange() throws Exception {
    setupInitialAndIncrementalKeys();
    incrementalReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    int expectedCommandCount = INCREMENTAL_KEY_COUNT / SPLIT_MAX_ENTRIES;
    List<OmIncrementalReplicationTask> executingTasks = listTasks(bucketReplicationInfo, TaskStatus.EXECUTING);
    assertEquals(expectedCommandCount, executingTasks.size());
    assertEquals(expectedCommandCount, pollAllCommands().size());

    // Nothing is re-issued while the commands are still in flight
    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);
    assertEquals(0, pollAllCommands().size());

    // Simulate the in-memory state of a new OM leader: the commands are not in flight anymore
    commandManager.resetCommandInfoMaps();

    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    // All the executing tasks are re-issued with new commands
    assertEquals(expectedCommandCount, pollAllCommands().size());
    List<OmIncrementalReplicationTask> reissuedTasks = listTasks(bucketReplicationInfo, TaskStatus.EXECUTING);
    assertEquals(expectedCommandCount, reissuedTasks.size());
    assertTrue(listTasks(bucketReplicationInfo, TaskStatus.PENDING).isEmpty());
    Map<Long, Long> previousCommandIds = new HashMap<>();
    executingTasks.forEach(task -> previousCommandIds.put(task.getTaskId(), task.getCommandId()));
    for (OmIncrementalReplicationTask reissuedTask : reissuedTasks) {
      assertTrue(previousCommandIds.containsKey(reissuedTask.getTaskId()));
      assertNotEquals(previousCommandIds.get(reissuedTask.getTaskId()), reissuedTask.getCommandId());
      assertTrue(commandManager.isCommandInFlight(Type.bucketReplicationTaskCommand, reissuedTask.getCommandId()));
      // Re-issuing a task is not counted as a retry
      assertEquals(0, reissuedTask.getRetryTimes());
    }
  }

  @Test
  void testExecuteWithMaxExecutingTasks() throws Exception {
    setupInitialAndIncrementalKeys();
    incrementalReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    OmIncrementalReplicationInstance incrementalReplicationInstance =
        bucketReplicationInfo.getIncrementalReplicationInstance();
    assertNotNull(incrementalReplicationInstance);

    // Put some "mock" in-flight executing tasks so the actual execute will only send 1 command (since
    // it is already hitting the max executing task count).
    int numOfExistingExecutingTasks = MAX_EXECUTING_TASKS_COUNT - 1;
    for (int i = 0; i < numOfExistingExecutingTasks; i++) {
      long taskId = HddsIdFactory.getLongId();
      long commandId = sendMockCommand(bucketReplicationInfo, taskId);
      OmIncrementalReplicationTask mockTask = OmIncrementalReplicationTask.newBuilder()
          .setTaskId(taskId)
          .setCommandId(commandId)
          .setJobworkerId(jobworkers.get(0).getUuid())
          .setDiffToken(RandomStringUtils.secure().nextAlphanumeric(10))
          .setNumOfEntries(SPLIT_MAX_ENTRIES)
          .setModificationTime(Time.now())
          .build();
      OmBucketReplicationTaskKey executingKey = new OmBucketReplicationTaskKey(
          bucketReplicationInfo.getId(), TaskStatus.EXECUTING.name(), taskId);
      metadataManager.getIncrementalReplicationTaskTable().addCacheEntry(new CacheKey<>(executingKey),
          CacheValue.get(2, mockTask));
      metadataManager.getIncrementalReplicationTaskTable().put(executingKey, mockTask);
    }
    pollAllCommands();

    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);
    assertEquals(1, pollAllCommands().size());
    assertEquals(MAX_EXECUTING_TASKS_COUNT, listTasks(bucketReplicationInfo, TaskStatus.EXECUTING).size());

    incrementalReplicationTask.doExecute(jobworkerNodeManager, commandManager);
    // No commands will be sent since the number of executing tasks already hit the configured limit
    assertEquals(0, pollAllCommands().size());
    assertEquals(MAX_EXECUTING_TASKS_COUNT, listTasks(bucketReplicationInfo, TaskStatus.EXECUTING).size());
  }

  /**
   * Create the keys and the snapshot left by the batch replication, then create the keys that will be part of
   * the incremental replication snapdiff (both CREATE and MODIFY diffs).
   */
  private void setupInitialAndIncrementalKeys() throws IOException {
    for (int i = 1; i <= INITIAL_KEY_COUNT; i++) {
      createAndCommitKey(getTestName().toLowerCase() + "-key" + i);
    }
    writeClient.createSnapshot(bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
        baseSnapshotName);

    for (int i = 1; i <= INCREMENTAL_KEY_COUNT; i++) {
      createAndCommitKey(getTestName().toLowerCase() + "-key" + i);
    }
  }

  private List<OmIncrementalReplicationTask> listTasks(OmBucketReplicationInfo bucketReplicationInfo,
      TaskStatus taskStatus) throws IOException {
    return bucketReplicationManager.listIncrementalReplicationTasks(bucketReplicationInfo.getId(),
        taskStatus.name(), Integer.MAX_VALUE);
  }

  private List<OMJobworkerCommand> pollAllCommands() {
    List<OMJobworkerCommand> allCommands = new ArrayList<>();
    for (JobworkerDetails jobworker : jobworkers) {
      allCommands.addAll(jobworkerNodeManager.pollJobworkerCommand(jobworker.getUuid()));
    }
    return allCommands;
  }

  private long sendMockCommand(OmBucketReplicationInfo bucketReplicationInfo, long taskId) throws IOException {
    OmIncrementalReplicationInstance incrementalReplicationInstance =
        bucketReplicationInfo.getIncrementalReplicationInstance();
    BucketReplicationTaskCommand command = new BucketReplicationTaskCommand.Builder()
        .setTaskId(taskId)
        .setReplicationId(bucketReplicationInfo.getId())
        .setSourceOmServiceId(ozoneManager.getOMServiceId())
        .setSourceVolume(bucketReplicationInfo.getVolumeName())
        .setSourceBucket(bucketReplicationInfo.getBucketName())
        .setTargetOmServiceId(bucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStage(BucketReplicationStage.INCREMENTAL_REPLICATION)
        .setIncrementalReplicationTaskCommand(new IncrementalReplicationTaskCommand.Builder()
            .setFromSnapshot(incrementalReplicationInstance.getFromSnapshot())
            .setToSnapshot(incrementalReplicationInstance.getToSnapshot())
            .setToken("")
            .setPageSize(SPLIT_MAX_ENTRIES)
            .setForceFullDiff(false)
            .setDisableNativeDiff(false)
            .setRetryDiffs(Collections.emptyList())
            .build())
        .build();
    return commandManager.sendCommand(jobworkers.get(0).getUuid(), command);
  }

  private void createAndCommitKey(String keyName) throws IOException {
    OmKeyArgs keyArg = new OmKeyArgs.Builder()
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setKeyName(keyName)
        .setAcls(Collections.emptyList())
        .setReplicationConfig(StandaloneReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setLocationInfoList(new ArrayList<>())
        .setOwnerName("user" + RandomStringUtils.secure().nextNumeric(5))
        .build();
    // Open and Commit the Key in the Key Manager.
    OpenKeySession session = writeClient.openKey(keyArg);
    keyArg.addLocationInfo(writeClient.allocateBlock(keyArg, session.getId(), new ExcludeList()));
    writeClient.commitKey(keyArg, session.getId());
  }

  private CommandStatus createCommandStatus(long taskId, long cmdId, String replicationId,
      BucketReplicationStage bucketReplicationStage, int replicatedDiffCount) {
    IncrementalReplicationResultsProto incrementalReplicationResults =
        IncrementalReplicationResultsProto.newBuilder()
            .setReplicatedDiffCount(replicatedDiffCount)
            .build();

    BucketReplicationTaskResultsProto results = BucketReplicationTaskResultsProto.newBuilder()
        .setTaskId(taskId)
        .setReplicationId(replicationId)
        .setBucketReplicationStage(bucketReplicationStage.toProto())
        .setIncrementalReplicationResults(incrementalReplicationResults)
        .build();

    CommandExecutionResultsProto executionResults = CommandExecutionResultsProto.newBuilder()
        .setBucketReplicationTaskResults(results)
        .build();

    return CommandStatus.newBuilder()
        .setOmServiceId(ozoneManager.getOMServiceId())
        .setCmdId(cmdId)
        .setType(Type.bucketReplicationTaskCommand)
        .setStatus(Status.SUCCEEDED)
        .setResultCode(CommandResultCode.SUCCESS)
        .setExecutionResults(executionResults)
        .build();
  }
}
