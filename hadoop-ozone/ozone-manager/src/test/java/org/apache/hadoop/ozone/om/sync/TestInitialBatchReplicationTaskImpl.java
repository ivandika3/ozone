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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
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
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.InitialBatchReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto.Type;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.scm.container.common.helpers.ExcludeList;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.conf.OMJobworkerConfiguration;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.InitialBatchReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.OMJobworkerCommand;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmTestManagers;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmInitialBatchReplicationInstance;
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
 * Test class for {@link InitialBatchReplicationTaskImpl}.
 * TODO(BR): Test more scenarios
 *  - Failure scenarios
 *    - Interruption
 *    - Resending failed keys
 */
@Timeout(150)
public class TestInitialBatchReplicationTaskImpl extends OzoneTestBase {
  private static final String TARGET_OM_SERVICE_ID = "target-service";
  // This means there are 4 batches
  private static final int KEY_COUNT = 20;
  private static final int SPLIT_MAX_ENTRIES = 5;
  private static final int MAX_RETRY_COUNT = 3;
  private static final long SPLIT_MAX_SIZE = OzoneConsts.KB;
  private static final long INTERVAL_MS = 100;
  private static final long TASK_EXPIRE_MS = 600_000;
  private static final int MAX_EXECUTING_TASKS_COUNT = 5;
  private static final int NUM_OF_JOBWORKERS = 3;

  @TempDir
  private File testDir;

  private OzoneManager ozoneManager;
  private OMMetadataManager metadataManager;
  private BucketReplicationManager bucketReplicationManager;
  private JobworkerNodeManager jobworkerNodeManager;
  private OMJobworkerCommandManager commandManager;
  private OmBucketReplicationArgs bucketReplicationArgs;
  private InitialBatchReplicationTaskImpl initialBatchReplicationTask;
  private OzoneManagerProtocol writeClient;
  private List<JobworkerDetails> jobworkers;

  @BeforeEach
  public void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    // The jobworker command manager is only created when the jobworker service is enabled
    conf.setBoolean("ozone.om.jobworker.service.enabled", true);
    conf.setInt(OMJobworkerConfiguration.getGrpcPortKey(), 0);

    BucketReplicationConfiguration bucketReplicationConfiguration =
        conf.getObject(BucketReplicationConfiguration.class);
    bucketReplicationConfiguration.setBatchReplicationMaxRetryCount(MAX_RETRY_COUNT);
    bucketReplicationConfiguration.setBatchReplicationSplitMaxEntries(SPLIT_MAX_ENTRIES);
    bucketReplicationConfiguration.setBatchReplicationSplitMaxSize(SPLIT_MAX_SIZE);
    bucketReplicationConfiguration.setBatchReplicationIntervalMs(INTERVAL_MS);
    bucketReplicationConfiguration.setBatchReplicationTaskExpireMs(TASK_EXPIRE_MS);
    bucketReplicationConfiguration.setBatchReplicationMaxExecutingTasksCount(MAX_EXECUTING_TASKS_COUNT);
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
        .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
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

    initialBatchReplicationTask = new InitialBatchReplicationTaskImpl(bucketReplicationArgs, ozoneManager,
        bucketReplicationManager);

    for (int i = 1; i <= KEY_COUNT; i++) {
      createAndCommitKey(bucketReplicationArgs.getVolumeName(), bucketReplicationArgs.getBucketName(),
          getTestName().toLowerCase() + "-key" + i, 1);
    }
  }

  @AfterEach
  public void cleanup() throws Exception {
    if (ozoneManager != null && ozoneManager.stop()) {
      ozoneManager.join();
    }
  }

  @Test
  void testPreExecute() throws Exception {
    initialBatchReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotNull(bucketReplicationInfo);
    OmInitialBatchReplicationInstance initialBatchReplicationInstance =
        bucketReplicationInfo.getInitialBatchReplicationInstance();
    assertNotNull(initialBatchReplicationInstance);
    String snapshotName = initialBatchReplicationInstance.getSnapshotName();
    assertEquals(OmBucketReplicationInfo.getBaseSnapshotName(bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(), bucketReplicationArgs.getTargetBucketName()), snapshotName);
    SnapshotInfo snapshotInfo = ozoneManager.getSnapshotInfo(bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(), snapshotName);
    assertEquals(SnapshotStatus.SNAPSHOT_ACTIVE, snapshotInfo.getSnapshotStatus());

    assertNotNull(initialBatchReplicationInstance.getStartTime());
    assertNull(initialBatchReplicationInstance.getEndTime());

    List<OmBatchReplicationTask> pendingTasks = bucketReplicationManager.listBatchReplicationTasks(
        bucketReplicationInfo.getId(), TaskStatus.PENDING.name(), Integer.MAX_VALUE);
    int currentKeyCount = 0;
    assertEquals(KEY_COUNT / SPLIT_MAX_ENTRIES, pendingTasks.size());
    for (OmBatchReplicationTask batchReplicationTask : pendingTasks) {
      // PreExecute won't set jobworker ID
      assertNull(batchReplicationTask.getJobworkerId());
      assertEquals(SPLIT_MAX_ENTRIES, batchReplicationTask.getNumOfEntries());
      assertEquals(0, batchReplicationTask.getRetryTimes());
      currentKeyCount += batchReplicationTask.getNumOfEntries();
    }
    assertEquals(KEY_COUNT, currentKeyCount);

    // Run preExecute again, this time it will be ignored since preExecute was already run
    initialBatchReplicationTask.preExecute();
    assertEquals(pendingTasks.size(), bucketReplicationManager.listBatchReplicationTasks(
        bucketReplicationInfo.getId(), TaskStatus.PENDING.name(), Integer.MAX_VALUE).size());
  }

  @Test
  void testExecute() throws Exception {
    initialBatchReplicationTask.preExecute();

    // Asynchronously execute
    AtomicReference<Exception> executeException = new AtomicReference<>();
    Thread executeThread = new Thread(() -> {
      try {
        initialBatchReplicationTask.execute();
      } catch (Exception e) {
        executeException.set(e);
      }
    });
    executeThread.start();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotNull(bucketReplicationInfo);

    // Check that all the expected commands are now part of the EXECUTING
    int expectedCommandCount = KEY_COUNT / SPLIT_MAX_ENTRIES;
    GenericTestUtils.waitFor(() -> {
      try {
        return listTasks(bucketReplicationInfo, TaskStatus.EXECUTING).size() == expectedCommandCount &&
            listTasks(bucketReplicationInfo, TaskStatus.PENDING).isEmpty();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }, (int) INTERVAL_MS, 10_000);

    // Check that the commands are sent to the jobworker
    List<OMJobworkerCommand> allCommands = new ArrayList<>();
    for (JobworkerDetails jobworker : jobworkers) {
      List<OMJobworkerCommand> commands = jobworkerNodeManager.pollJobworkerCommand(jobworker.getUuid());
      allCommands.addAll(commands);

      for (OMJobworkerCommand command : commands) {
        BucketReplicationTaskCommand taskCommand = (BucketReplicationTaskCommand) command;
        CommandStatus commandStatus = createCommandStatus(taskCommand.getTaskId(), command.getId(),
            bucketReplicationInfo.getId(), taskCommand.getBucketReplicationStage(),
            taskCommand.getInitialBatchReplicationTaskCommand().getNumOfEntries());
        commandManager.processStatusUpdate(jobworker, commandStatus);
      }
    }
    assertEquals(expectedCommandCount, allCommands.size());

    // Execute thread should detect that there are no outstanding commands and terminate
    executeThread.join();
    assertNull(executeException.get());

    // Ensure the bucket replication stage is updated
    initialBatchReplicationTask.postExecute();

    OmBucketReplicationInfo postExecuteBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStage.INCREMENTAL_REPLICATION,
        postExecuteBucketReplicationInfo.getBucketReplicationStage());
  }

  @Test
  void testExecuteWithExpiredTasks() throws Exception {
    // Do one batch replication iteration to have some executing tasks
    initialBatchReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotNull(bucketReplicationInfo);
    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    int expectedCommandCount = KEY_COUNT / SPLIT_MAX_ENTRIES;
    List<OmBatchReplicationTask> executingTasks = listTasks(bucketReplicationInfo, TaskStatus.EXECUTING);
    assertEquals(expectedCommandCount, executingTasks.size());
    assertTrue(listTasks(bucketReplicationInfo, TaskStatus.PENDING).isEmpty());

    // Drain the first set of commands
    assertEquals(expectedCommandCount, pollAllCommands().size());

    // Pick one of the executing tasks to "expire" (i.e. modificationTime will be set to expired time)
    OmBatchReplicationTask batchReplicationTaskToExpire = executingTasks.get(0);
    long expiredTime = Time.now() - TASK_EXPIRE_MS - 10000;
    OmBatchReplicationTask expiredBatchReplicationTask = batchReplicationTaskToExpire
        .toBuilder()
        .setModificationTime(expiredTime)
        .build();
    OmBucketReplicationTaskKey executingExpiredKey = new OmBucketReplicationTaskKey(
        bucketReplicationInfo.getId(), TaskStatus.EXECUTING.name(), batchReplicationTaskToExpire.getTaskId());
    metadataManager.getBatchReplicationTaskTable().addCacheEntry(new CacheKey<>(executingExpiredKey),
        CacheValue.get(2, expiredBatchReplicationTask));
    metadataManager.getBatchReplicationTaskTable().put(executingExpiredKey, expiredBatchReplicationTask);

    // The EXECUTING task should be requeued to the PENDING tasks and put back to the EXECUTING tasks, but
    // with different command ID (since it is resent)
    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    // Check that only the requeued command is sent to the jobworker
    assertEquals(1, pollAllCommands().size());
    assertTrue(commandManager.isCommandInFlight(Type.bucketReplicationTaskCommand,
        metadataManager.getBatchReplicationTaskTable().get(executingExpiredKey).getCommandId()));
    // The command of the expired task is not tracked anymore
    assertNotInFlight(batchReplicationTaskToExpire);

    OmBatchReplicationTask retriedBatchReplicationTask =
        metadataManager.getBatchReplicationTaskTable().get(executingExpiredKey);
    assertNotNull(retriedBatchReplicationTask);
    assertNotEquals(batchReplicationTaskToExpire.getCommandId(), retriedBatchReplicationTask.getCommandId());
    assertEquals(batchReplicationTaskToExpire.getTaskId(), retriedBatchReplicationTask.getTaskId());
  }

  /**
   * A new OM leader starts without any in-flight commands, so the persisted EXECUTING tasks would never get
   * a command status. Ensure that they are re-issued instead of being stuck until they expire.
   */
  @Test
  void testExecuteAfterLeaderChange() throws Exception {
    initialBatchReplicationTask.preExecute();

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    int expectedCommandCount = KEY_COUNT / SPLIT_MAX_ENTRIES;
    List<OmBatchReplicationTask> executingTasks = listTasks(bucketReplicationInfo, TaskStatus.EXECUTING);
    assertEquals(expectedCommandCount, executingTasks.size());
    assertEquals(expectedCommandCount, pollAllCommands().size());

    // Nothing is re-issued while the commands are still in flight
    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);
    assertEquals(0, pollAllCommands().size());

    // Simulate the in-memory state of a new OM leader: the commands are not in flight anymore
    commandManager.resetCommandInfoMaps();

    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);

    // All the executing tasks are re-issued with new commands
    assertEquals(expectedCommandCount, pollAllCommands().size());
    List<OmBatchReplicationTask> reissuedTasks = listTasks(bucketReplicationInfo, TaskStatus.EXECUTING);
    assertEquals(expectedCommandCount, reissuedTasks.size());
    assertTrue(listTasks(bucketReplicationInfo, TaskStatus.PENDING).isEmpty());
    Map<Long, Long> previousCommandIds = new HashMap<>();
    executingTasks.forEach(task -> previousCommandIds.put(task.getTaskId(), task.getCommandId()));
    for (OmBatchReplicationTask reissuedTask : reissuedTasks) {
      assertTrue(previousCommandIds.containsKey(reissuedTask.getTaskId()));
      assertNotEquals(previousCommandIds.get(reissuedTask.getTaskId()), reissuedTask.getCommandId());
      assertTrue(commandManager.isCommandInFlight(Type.bucketReplicationTaskCommand, reissuedTask.getCommandId()));
      // Re-issuing a task is not counted as a retry
      assertEquals(0, reissuedTask.getRetryTimes());
    }
  }

  @Test
  void testExecuteWithMaxExecutingTasks() throws Exception {
    initialBatchReplicationTask.preExecute();
    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotNull(bucketReplicationInfo);
    // Put some "mock" in-flight executing tasks so the actual execute will only send 1 command (since
    // it is already hitting the max executing task count).
    int numOfExistingExecutingTasks = MAX_EXECUTING_TASKS_COUNT - 1;
    for (int i = 0; i < numOfExistingExecutingTasks; i++) {
      long taskId = HddsIdFactory.getLongId();
      long commandId = sendMockCommand(bucketReplicationInfo, taskId);
      OmBatchReplicationTask batchReplicationTask = OmBatchReplicationTask.newBuilder()
          .setTaskId(taskId)
          .setCommandId(commandId)
          .setJobworkerId(jobworkers.get(0).getUuid())
          .setStartKey(String.valueOf(i))
          .setNumOfEntries(SPLIT_MAX_ENTRIES)
          .setModificationTime(Time.now())
          .build();
      OmBucketReplicationTaskKey executingKey = new OmBucketReplicationTaskKey(
          bucketReplicationInfo.getId(), TaskStatus.EXECUTING.name(), taskId);
      metadataManager.getBatchReplicationTaskTable().addCacheEntry(new CacheKey<>(executingKey),
          CacheValue.get(2, batchReplicationTask));
      metadataManager.getBatchReplicationTaskTable().put(executingKey, batchReplicationTask);
    }
    pollAllCommands();

    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);
    assertEquals(1, pollAllCommands().size());
    assertEquals(MAX_EXECUTING_TASKS_COUNT, listTasks(bucketReplicationInfo, TaskStatus.EXECUTING).size());

    initialBatchReplicationTask.doExecute(jobworkerNodeManager, commandManager);
    // No commands will be sent since the number of executing tasks already hit the configured limit
    assertEquals(0, pollAllCommands().size());
    assertEquals(MAX_EXECUTING_TASKS_COUNT, listTasks(bucketReplicationInfo, TaskStatus.EXECUTING).size());
  }

  private List<OmBatchReplicationTask> listTasks(OmBucketReplicationInfo bucketReplicationInfo,
      TaskStatus taskStatus) throws IOException {
    return bucketReplicationManager.listBatchReplicationTasks(bucketReplicationInfo.getId(), taskStatus.name(),
        Integer.MAX_VALUE);
  }

  private List<OMJobworkerCommand> pollAllCommands() {
    List<OMJobworkerCommand> allCommands = new ArrayList<>();
    for (JobworkerDetails jobworker : jobworkers) {
      allCommands.addAll(jobworkerNodeManager.pollJobworkerCommand(jobworker.getUuid()));
    }
    return allCommands;
  }

  private void assertNotInFlight(OmBatchReplicationTask batchReplicationTask) {
    assertFalse(commandManager.isCommandInFlight(Type.bucketReplicationTaskCommand,
        batchReplicationTask.getCommandId()));
  }

  private long sendMockCommand(OmBucketReplicationInfo bucketReplicationInfo, long taskId) throws IOException {
    BucketReplicationTaskCommand command = new BucketReplicationTaskCommand.Builder()
        .setTaskId(taskId)
        .setReplicationId(bucketReplicationInfo.getId())
        .setSourceOmServiceId(ozoneManager.getOMServiceId())
        .setSourceVolume(bucketReplicationInfo.getVolumeName())
        .setSourceBucket(bucketReplicationInfo.getBucketName())
        .setTargetOmServiceId(bucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
        .setInitialBatchReplicationTaskCommand(new InitialBatchReplicationTaskCommand.Builder()
            .setSourceSnapshot("snapshot")
            .setSnapshotKeyPrefix("prefix")
            .setStartKey("")
            .setNumOfEntries(SPLIT_MAX_ENTRIES)
            .setRetryKeys(Collections.emptyList())
            .build())
        .build();
    return commandManager.sendCommand(jobworkers.get(0).getUuid(), command);
  }

  private void createAndCommitKey(String volumeName, String bucketName, String keyName, int numBlocks)
      throws IOException {
    OmKeyArgs keyArg = new OmKeyArgs.Builder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setKeyName(keyName)
        .setAcls(Collections.emptyList())
        .setReplicationConfig(StandaloneReplicationConfig.getInstance(ReplicationFactor.ONE))
        .setLocationInfoList(new ArrayList<>())
        .setOwnerName("user" + RandomStringUtils.secure().nextNumeric(5))
        .build();
    // Open and Commit the Key in the Key Manager.
    OpenKeySession session = writeClient.openKey(keyArg);
    for (int i = 0; i < numBlocks; i++) {
      keyArg.addLocationInfo(writeClient.allocateBlock(keyArg, session.getId(), new ExcludeList()));
    }
    writeClient.commitKey(keyArg, session.getId());
  }

  private CommandStatus createCommandStatus(long taskId, long cmdId, String replicationId,
      BucketReplicationStage bucketReplicationStage, int replicatedKeyCount) {
    InitialBatchReplicationResultsProto initialBatchReplicationResults =
        InitialBatchReplicationResultsProto.newBuilder()
            .setReplicatedKeyCount(replicatedKeyCount)
            .build();

    BucketReplicationTaskResultsProto results = BucketReplicationTaskResultsProto.newBuilder()
        .setTaskId(taskId)
        .setReplicationId(replicationId)
        .setBucketReplicationStage(bucketReplicationStage.toProto())
        .setInitialBatchReplicationResults(initialBatchReplicationResults)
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
