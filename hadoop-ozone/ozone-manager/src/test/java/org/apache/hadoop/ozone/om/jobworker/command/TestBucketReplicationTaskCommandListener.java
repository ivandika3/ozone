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

package org.apache.hadoop.ozone.om.jobworker.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.HddsIdFactory;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.JobworkerDetails;
import org.apache.hadoop.hdds.protocol.MockJobworkerDetails;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BatchReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BucketReplicationTaskResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandExecutionResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandResultCode;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandStatus;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandStatus.Status;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.InitialBatchReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto.Type;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto.DiffTypeProto;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.hdds.utils.db.Table.KeyValue;
import org.apache.hadoop.hdds.utils.db.TableIterator;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.conf.OMJobworkerConfiguration;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.IncrementalReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.InitialBatchReplicationTaskCommand;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OmTestManagers;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerNodeManager;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.sync.BucketReplicationConfiguration;
import org.apache.hadoop.ozone.om.sync.BucketReplicationManager;
import org.apache.hadoop.ozone.om.sync.BucketReplicationService;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Test class for {@link BucketReplicationTaskCommandListener}.
 */
@Timeout(30)
public class TestBucketReplicationTaskCommandListener {
  private static final String SOURCE_OM_SERVICE_ID = "source-om-service";
  private static final String TARGET_OM_SERVICE_ID = "target-om-service";
  private static final String SOURCE_SNAPSHOT = "source-snapshot";
  private static final String TO_SNAPSHOT = "source-snapshot-1";
  private static final String SNAPSHOT_KEY_PREFIX = OmSnapshotManager.getSnapshotPrefix(SOURCE_SNAPSHOT);
  private static final String START_KEY = "";
  private static final String START_TOKEN = "";
  private static final int NUM_OF_ENTRIES = 3;
  private static final AtomicLong TRANSACTION_LOG_INDEX = new AtomicLong();

  private static OmBucketReplicationInfo omBucketReplicationInfo;

  @TempDir
  private static File tempDir;

  private static OzoneManager ozoneManager;
  private static OMMetadataManager metadataManager;
  private static JobworkerNodeManager jobworkerNodeManager;
  private static OMJobworkerCommandManager commandManager;
  private static String bucketReplicationKey;
  private static OmBucketReplicationArgs bucketReplicationArgs;
  private static BucketReplicationManager bucketReplicationManager;
  private static BucketReplicationTaskCommandListener listener;
  private static UUID jobworker1Uuid;
  private static JobworkerDetails mockJobworker1Details;
  private static int batchReplicationMaxRetryCount;
  private static int incrementalReplicationMaxRetryCount;

  public static Stream<Arguments> replicationStage() {
    return Stream.of(
        arguments(BucketReplicationStage.BATCH_REPLICATION),
        arguments(BucketReplicationStage.INCREMENTAL_REPLICATION)
    );
  }

  @BeforeAll
  public static void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    // The bucket replication task command listener is only registered when the jobworker service is enabled
    conf.setBoolean("ozone.om.jobworker.service.enabled", true);
    conf.setInt(OMJobworkerConfiguration.getGrpcPortKey(), 0);
    System.setProperty(DBConfigFromFile.CONFIG_DIR, "/");
    ServerUtils.setOzoneMetaDirPath(conf, tempDir.toString());

    OmTestManagers omTestManagers = new OmTestManagers(conf);
    ozoneManager = omTestManagers.getOzoneManager();
    metadataManager = omTestManagers.getMetadataManager();
    jobworkerNodeManager = ozoneManager.getJobworkerNodemanager();
    commandManager = ozoneManager.getOMJobworkerCommandManager();
    bucketReplicationManager = ozoneManager.getBucketReplicationManager();
    BucketReplicationService bucketReplicationService =
        (BucketReplicationService) bucketReplicationManager.getBucketReplicationService();
    bucketReplicationService.suspend();

    listener = (BucketReplicationTaskCommandListener) commandManager.getListener(
        Type.bucketReplicationTaskCommand);
    jobworker1Uuid = UUID.randomUUID();
    mockJobworker1Details = MockJobworkerDetails.createJobworkerDetails(jobworker1Uuid.toString());
    ozoneManager.getJobworkerNodemanager().registerJobworker(mockJobworker1Details);
    batchReplicationMaxRetryCount =
        conf.getObject(BucketReplicationConfiguration.class).getBatchReplicationMaxRetryCount();
    incrementalReplicationMaxRetryCount =
        conf.getObject(BucketReplicationConfiguration.class).getIncrementalReplicationMaxRetryCount();

    String sourceVolume = "source-volume";
    String sourceBucket = "source-bucket";
    String targetVolume = "target-volume";
    String targetBucket = "target-bucket";

    bucketReplicationArgs = OmBucketReplicationArgs.newBuilder()
        .setVolumeName(sourceVolume)
        .setBucketName(sourceBucket)
        .setTargetServiceId(TARGET_OM_SERVICE_ID)
        .setTargetVolumeName(targetVolume)
        .setTargetBucketName(targetBucket)
        .build();

    final String bucketReplicationId = UUID.randomUUID().toString();
    final long trxLogIndex = TRANSACTION_LOG_INDEX.getAndIncrement();

    OMRequestTestUtils.addVolumeAndBucketToDB(sourceVolume, sourceBucket, metadataManager);

    omBucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationId)
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .setCreationTime(Time.now())
        .setModificationTime(Time.now())
        .setObjectID(trxLogIndex)
        .setUpdateID(trxLogIndex)
        .build();

    bucketReplicationKey = metadataManager.getBucketReplicationKey(
        bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(),
        bucketReplicationArgs.getTargetBucketName()
    );
  }

  @BeforeEach
  public void cleanupTables() throws Exception {
    try (TableIterator<OmBucketReplicationTaskKey, ? extends
        KeyValue<OmBucketReplicationTaskKey, OmBatchReplicationTask>>
             statusIter = metadataManager.getBatchReplicationTaskTable().iterator()) {
      while (statusIter.hasNext()) {
        OmBucketReplicationTaskKey key = statusIter.next().getKey();
        metadataManager.getBatchReplicationTaskTable().delete(key);
      }
    }

    try (TableIterator<OmBucketReplicationTaskKey, ? extends
        KeyValue<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>>
             statusIter = metadataManager.getIncrementalReplicationTaskTable().iterator()) {
      while (statusIter.hasNext()) {
        OmBucketReplicationTaskKey key = statusIter.next().getKey();
        metadataManager.getIncrementalReplicationTaskTable().delete(key);
      }
    }

    // clear remaining Jobworker command
    jobworkerNodeManager.pollJobworkerCommand(jobworker1Uuid);
  }

  @AfterAll
  public static void cleanup() throws Exception {
    if (ozoneManager != null && ozoneManager.stop()) {
      ozoneManager.join();
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testSuccessfulCommand(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    long cmdId = commandManager.sendCommand(jobworker1Uuid, command);
    CommandStatus status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
        Status.SUCCEEDED, CommandResultCode.SUCCESS, NUM_OF_ENTRIES, Collections.emptyMap(), Collections.emptyMap());
    commandManager.processStatusUpdate(mockJobworker1Details, status);
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      // Wait until the change has been flushed to the DB
      GenericTestUtils.waitFor(() -> {
        try {
          return metadataManager.getBatchReplicationTaskTable().isEmpty();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }, 10, 20);
      break;
    case INCREMENTAL_REPLICATION:
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      // Wait until the change has been flushed to the DB
      GenericTestUtils.waitFor(() -> {
        try {
          return metadataManager.getIncrementalReplicationTaskTable().isEmpty();
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }, 10, 20);
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testSuccessfulCommandWithMismatchCommandInfo(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    long cmdId = commandManager.sendCommand(jobworker1Uuid, command);
    BucketReplicationTaskCommand otherCommand;
    long otherCmdId;
    CommandStatus commandStatus;

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      otherCommand = new BucketReplicationTaskCommand.Builder()
          .setTaskId(HddsIdFactory.getLongId())
          .setReplicationId(omBucketReplicationInfo.getId())
          .setCommandId(HddsIdFactory.getLongId())
          .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
          .setSourceVolume(omBucketReplicationInfo.getVolumeName())
          .setSourceBucket(omBucketReplicationInfo.getBucketName())
          .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .setBucketReplicationStage(bucketReplicationStage)
          .setInitialBatchReplicationTaskCommand(command.getInitialBatchReplicationTaskCommand())
          .build();
      // This command ID is not the one persisted, so task update should not do anything
      otherCmdId = commandManager.sendCommand(jobworker1Uuid, otherCommand);

      commandStatus = createCommandStatus(otherCmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.SUCCEEDED, CommandResultCode.SUCCESS, NUM_OF_ENTRIES, Collections.emptyMap(), Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, commandStatus);

      // Task should still exist
      assertTrue(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      break;
    case INCREMENTAL_REPLICATION:
      otherCommand = new BucketReplicationTaskCommand.Builder()
          .setTaskId(HddsIdFactory.getLongId())
          .setReplicationId(omBucketReplicationInfo.getId())
          .setCommandId(HddsIdFactory.getLongId())
          .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
          .setSourceVolume(omBucketReplicationInfo.getVolumeName())
          .setSourceBucket(omBucketReplicationInfo.getBucketName())
          .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .setBucketReplicationStage(bucketReplicationStage)
          .setIncrementalReplicationTaskCommand(command.getIncrementalReplicationTaskCommand())
          .build();
      // This command ID is not the one persisted, so task update should not do anything
      otherCmdId = commandManager.sendCommand(jobworker1Uuid, otherCommand);

      commandStatus = createCommandStatus(otherCmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.SUCCEEDED, CommandResultCode.SUCCESS, NUM_OF_ENTRIES, Collections.emptyMap(), Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, commandStatus);

      // Task should still exist
      assertTrue(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testCommandFailedWithRetry(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    persistTaskToDB(command, Status.EXECUTING.name());
    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());

    long cmdId;
    CommandStatus status;
    OmBucketReplicationTaskKey pendingKey;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.COMMAND_EXPIRED, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      pendingKey =
          new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask retryCommand =
          metadataManager.getBatchReplicationTaskTable().get(pendingKey);
      assertNotNull(retryCommand);
      assertEquals(executingBatchReplicationTask.getCommandId(), retryCommand.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), retryCommand.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), retryCommand.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), retryCommand.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), retryCommand.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes() + 1, retryCommand.getRetryTimes());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.COMMAND_EXPIRED, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      pendingKey =
          new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask retryIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(pendingKey);
      assertNotNull(retryIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), retryIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          retryIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), retryIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          retryIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          retryIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes() + 1,
          retryIncrementalReplicationTask.getRetryTimes());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testCommandWithUnretriableErrors(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    persistTaskToDB(command, Status.EXECUTING.name());

    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey failedCommandKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.FAILED.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.VOLUME_NOT_FOUND, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask failedBatchReplicationTask = metadataManager.getBatchReplicationTaskTable()
          .get(failedCommandKey);

      assertNotNull(failedBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), failedBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), failedBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), failedBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), failedBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), failedBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), failedBatchReplicationTask.getRetryTimes());

      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.VOLUME_NOT_FOUND, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask failedIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(failedCommandKey);

      assertNotNull(failedIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), failedIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          failedIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), failedIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          failedIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          failedIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          failedIncrementalReplicationTask.getRetryTimes());

      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testExceedMaxRetryTimes(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage,
        getMaxRetryCount(bucketReplicationStage));

    persistTaskToDB(command, Status.EXECUTING.name());

    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey failedCommandKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.FAILED.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.COMMAND_REJECTED, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask failedBatchReplicationTask = metadataManager.getBatchReplicationTaskTable()
          .get(failedCommandKey);

      assertNotNull(failedBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), failedBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), failedBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), failedBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), failedBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), failedBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), failedBatchReplicationTask.getRetryTimes());

      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.VOLUME_NOT_FOUND, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask failedIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(failedCommandKey);

      assertNotNull(failedIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), failedIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          failedIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), failedIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          failedIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          failedIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          failedIncrementalReplicationTask.getRetryTimes());

      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testPartialReplicationFailures(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    persistTaskToDB(command, Status.EXECUTING.name());

    final int replicatedCount = 5;
    final int failedKeyCount = 3;
    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey pendingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<String, CommandResultCode> failedKeys = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        // COMMAND_EXPIRED is a retriable failure
        failedKeys.put(String.valueOf(i), CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount, failedKeys,
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed keys
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask retryBatchReplicationTaskCommand =
          metadataManager.getBatchReplicationTaskTable().get(pendingKey);
      assertNotNull(retryBatchReplicationTaskCommand);
      assertEquals(executingBatchReplicationTask.getCommandId(), retryBatchReplicationTaskCommand.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), retryBatchReplicationTaskCommand.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), retryBatchReplicationTaskCommand.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), retryBatchReplicationTaskCommand.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), retryBatchReplicationTaskCommand.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes() + 1, retryBatchReplicationTaskCommand.getRetryTimes());
      assertNotNull(retryBatchReplicationTaskCommand.getRetryKeys());
      assertEquals(failedKeys.size(), retryBatchReplicationTaskCommand.getRetryKeys().size());
      assertEquals(failedKeys.keySet(), new HashSet<>(retryBatchReplicationTaskCommand.getRetryKeys()));
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<DiffReportEntryProto, CommandResultCode> failedDiffs = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        // COMMAND_EXPIRED is a retriable failure
        DiffReportEntryProto diffReportEntry = DiffReportEntryProto.newBuilder()
                .setDiffType(DiffTypeProto.CREATE)
                .setSourcePath(String.valueOf(i))
                .build();
        failedDiffs.put(diffReportEntry, CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount,
          Collections.emptyMap(), failedDiffs);
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed diffs
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask retryIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(pendingKey);
      assertNotNull(retryIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), retryIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          retryIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), retryIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          retryIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          retryIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes() + 1,
          retryIncrementalReplicationTask.getRetryTimes());
      assertNotNull(retryIncrementalReplicationTask.getRetryDiffs());
      assertEquals(failedDiffs.size(), retryIncrementalReplicationTask.getRetryDiffs().size());
      assertEquals(failedDiffs.keySet(), new HashSet<>(retryIncrementalReplicationTask.getRetryDiffs()));
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testPartialReplicationFailuresWithSomeUnretriableExceptions(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    persistTaskToDB(command, Status.EXECUTING.name());

    final int replicatedCount = 2;
    final int failedKeyCount = 3;
    int unretriableFailedKeyCount = 0;

    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey failedCommandKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.FAILED.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<String, CommandResultCode> failedKeys = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        CommandResultCode commandResultCode;
        if (i % 2 == 0) {
          // QUOTA_EXCEEDED is an unretriable failure
          commandResultCode = CommandResultCode.QUOTA_EXCEEDED;
          unretriableFailedKeyCount++;
        } else {
          // COMMAND_EXPIRED is a retriable failure
          commandResultCode = CommandResultCode.COMMAND_EXPIRED;
        }
        failedKeys.put(String.valueOf(i), commandResultCode);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount, failedKeys,
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      // However, it should still retain the failed keys for future retries or bookkeeping
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask failedBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(failedCommandKey);
      assertNotNull(failedBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), failedBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), failedBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), failedBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), failedBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), failedBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), failedBatchReplicationTask.getRetryTimes());
      assertNotNull(failedBatchReplicationTask.getRetryKeys());
      // Only the retriable keys will be put to the pending commands, this might be changed in the future
      assertEquals(failedKeys.size() - unretriableFailedKeyCount, failedBatchReplicationTask.getRetryKeys().size());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<DiffReportEntryProto, CommandResultCode> failedDiffs = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        CommandResultCode commandResultCode;
        if (i % 2 == 0) {
          // QUOTA_EXCEEDED is an unretriable failure
          commandResultCode = CommandResultCode.QUOTA_EXCEEDED;
          unretriableFailedKeyCount++;
        } else {
          // COMMAND_EXPIRED is a retriable failure
          commandResultCode = CommandResultCode.COMMAND_EXPIRED;
        }
        DiffReportEntryProto diffReportEntry = DiffReportEntryProto.newBuilder()
            .setDiffType(DiffTypeProto.CREATE)
            .setSourcePath(String.valueOf(i))
            .build();
        failedDiffs.put(diffReportEntry, commandResultCode);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount,
          Collections.emptyMap(), failedDiffs);
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed diffs
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask failedIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(failedCommandKey);
      assertNotNull(failedIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), failedIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          failedIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), failedIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          failedIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          failedIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          failedIncrementalReplicationTask.getRetryTimes());
      assertNotNull(failedIncrementalReplicationTask.getRetryDiffs());
      // Only the retriable diffs will be put to the pending commands, this might be changed in the future
      assertEquals(failedDiffs.size() - unretriableFailedKeyCount,
          failedIncrementalReplicationTask.getRetryDiffs().size());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }

    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testPartialReplicationFailuresFallbackToFullReplication(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    // Note that the retry count should be zero
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    persistTaskToDB(command, Status.EXECUTING.name());

    // Note that the replicated count is 0
    final int replicatedCount = 0;
    final int failedKeyCount = 5;
    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey pendingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<String, CommandResultCode> failedKeys = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        CommandResultCode commandResultCode;
        if (i % 2 == 0) {
          // QUOTA_EXCEEDED is an unretriable failure
          commandResultCode = CommandResultCode.QUOTA_EXCEEDED;
        } else {
          // COMMAND_EXPIRED is a retriable failure
          commandResultCode = CommandResultCode.COMMAND_EXPIRED;
        }
        failedKeys.put(String.valueOf(i), commandResultCode);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount, failedKeys,
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed keys
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask retryBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(pendingKey);
      assertNotNull(retryBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), retryBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), retryBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), retryBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), retryBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), retryBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes() + 1, retryBatchReplicationTask.getRetryTimes());
      // Since replicatedCount = 0 and retryCount is 0, we simply retry the whole command without
      // adding the retry keys, essentially triggering a complete replication command
      assertNull(retryBatchReplicationTask.getRetryKeys());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<DiffReportEntryProto, CommandResultCode> failedDiffs = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        CommandResultCode commandResultCode;
        if (i % 2 == 0) {
          // QUOTA_EXCEEDED is an unretriable failure
          commandResultCode = CommandResultCode.QUOTA_EXCEEDED;
        } else {
          // COMMAND_EXPIRED is a retriable failure
          commandResultCode = CommandResultCode.COMMAND_EXPIRED;
        }
        DiffReportEntryProto diffReportEntry = DiffReportEntryProto.newBuilder()
            .setDiffType(DiffTypeProto.CREATE)
            .setSourcePath(String.valueOf(i))
            .build();
        failedDiffs.put(diffReportEntry, commandResultCode);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount,
          Collections.emptyMap(), failedDiffs);
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed diffs
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask retryIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(pendingKey);
      assertNotNull(retryIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), retryIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          retryIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), retryIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          retryIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          retryIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes() + 1,
          retryIncrementalReplicationTask.getRetryTimes());
      // Since replicatedCount = 0 and retryCount is 0, we simply retry the whole command without
      // adding the retry keys, essentially triggering a complete replication command
      assertNull(retryIncrementalReplicationTask.getRetryDiffs());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }

    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testPartialReplicationFailuresShouldNotFallbackToFullReplicationForRetryCommand(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    // Retry count is not zero, this means that this is a retry command since we cannot assume that we can
    // trigger full replication when replicated key count is zero since.
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 1);

    persistTaskToDB(command, Status.EXECUTING.name());

    // Note that the replicated count is 0
    final int replicatedCount = 0;
    final int failedKeyCount = 5;
    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey pendingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<String, CommandResultCode> failedKeys = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        failedKeys.put(String.valueOf(i), CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount, failedKeys,
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed diffs
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask retryBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(pendingKey);
      assertNotNull(retryBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), retryBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), retryBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), retryBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), retryBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), retryBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes() + 1, retryBatchReplicationTask.getRetryTimes());
      // Although replicatedCount is 0, since the retryCount is not 0, we cannot simply send
      // another full replication command since the previous retry might have replicated some keys
      assertNotNull(retryBatchReplicationTask.getRetryKeys());
      assertEquals(failedKeys.size(), retryBatchReplicationTask.getRetryKeys().size());
      assertEquals(failedKeys.keySet(), new HashSet<>(retryBatchReplicationTask.getRetryKeys()));
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<DiffReportEntryProto, CommandResultCode> failedDiffs = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        // COMMAND_EXPIRED is a retriable failure
        DiffReportEntryProto diffReportEntry = DiffReportEntryProto.newBuilder()
            .setDiffType(DiffTypeProto.CREATE)
            .setSourcePath(String.valueOf(i))
            .build();
        failedDiffs.put(diffReportEntry, CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount,
          Collections.emptyMap(), failedDiffs);
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command has been requeued to PENDING command with the retryCount incremented
      // Also check that the command contains the partially failed diffs
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask retryIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(pendingKey);
      assertNotNull(retryIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), retryIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          retryIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), retryIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          retryIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          retryIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes() + 1,
          retryIncrementalReplicationTask.getRetryTimes());
      assertNotNull(retryIncrementalReplicationTask.getRetryDiffs());
      // Although replicatedCount is 0, since the retryCount is not 0, we cannot simply send
      // another full replication command since the previous retry might have replicated some keys
      assertNotNull(retryIncrementalReplicationTask.getRetryDiffs());
      assertEquals(failedDiffs.size(), retryIncrementalReplicationTask.getRetryDiffs().size());
      assertEquals(failedDiffs.keySet(), new HashSet<>(retryIncrementalReplicationTask.getRetryDiffs()));
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }

    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertNotEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testPartialReplicationFailuresWithExceedMaxRetryTimes(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage,
        getMaxRetryCount(bucketReplicationStage));

    persistTaskToDB(command, Status.EXECUTING.name());

    final int replicatedCount = 5;
    final int failedKeyCount = 3;
    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey failedCommandKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.FAILED.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<String, CommandResultCode> failedKeys = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        // COMMAND_EXPIRED is a retriable command
        failedKeys.put(String.valueOf(i), CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount, failedKeys,
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      // However, it should still retain the failed keys for future retries or bookkeeping
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask failedBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(failedCommandKey);
      assertNotNull(failedBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), failedBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), failedBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), failedBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), failedBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), failedBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), failedBatchReplicationTask.getRetryTimes());
      assertNotNull(failedBatchReplicationTask.getRetryKeys());
      assertEquals(failedKeys.size(), failedBatchReplicationTask.getRetryKeys().size());
      assertEquals(failedKeys.keySet(), new HashSet<>(failedBatchReplicationTask.getRetryKeys()));
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<DiffReportEntryProto, CommandResultCode> failedDiffs = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        DiffReportEntryProto diffReportEntry = DiffReportEntryProto.newBuilder()
            .setDiffType(DiffTypeProto.CREATE)
            .setSourcePath(String.valueOf(i))
            .build();
        // COMMAND_EXPIRED is a retriable failure
        failedDiffs.put(diffReportEntry, CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, CommandResultCode.PARTIAL_REPLICATIONS, replicatedCount,
          Collections.emptyMap(), failedDiffs);
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      // However, it should still retain the failed keys for future retries or bookkeeping
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask failedIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(failedCommandKey);
      assertNotNull(failedIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), failedIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          failedIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), failedIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          failedIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          failedIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          failedIncrementalReplicationTask.getRetryTimes());
      assertNotNull(failedIncrementalReplicationTask.getRetryDiffs());
      assertEquals(failedDiffs.size(), failedIncrementalReplicationTask.getRetryDiffs().size());
      assertEquals(failedDiffs.keySet(), new HashSet<>(failedIncrementalReplicationTask.getRetryDiffs()));
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }

    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testPartialReplicationFailuresWithNullStatusCode(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    persistTaskToDB(command, Status.EXECUTING.name());

    // Note that the replicated count is 0
    final int replicatedCount = 5;
    final int failedKeyCount = 3;
    OmBucketReplicationTaskKey executingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.EXECUTING.name(), command.getTaskId());
    OmBucketReplicationTaskKey failedCommandKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.FAILED.name(), command.getTaskId());
    long cmdId;
    CommandStatus status;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<String, CommandResultCode> failedKeys = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        // COMMAND_EXPIRED is a retriable command
        failedKeys.put(String.valueOf(i), CommandResultCode.COMMAND_EXPIRED);
      }
      // Null resultCode will be translated to UNKNOWN_CODE
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, null, replicatedCount, failedKeys,
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask failedBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(failedCommandKey);
      assertNotNull(failedBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), failedBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), failedBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), failedBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), failedBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), failedBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), failedBatchReplicationTask.getRetryTimes());
      assertNull(failedBatchReplicationTask.getRetryKeys());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);

      Map<DiffReportEntryProto, CommandResultCode> failedDiffs = new HashMap<>();
      for (int i = 1; i <= failedKeyCount; i++) {
        DiffReportEntryProto diffReportEntry = DiffReportEntryProto.newBuilder()
            .setDiffType(DiffTypeProto.CREATE)
            .setSourcePath(String.valueOf(i))
            .build();
        // COMMAND_EXPIRED is a retriable failure
        failedDiffs.put(diffReportEntry, CommandResultCode.COMMAND_EXPIRED);
      }
      status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(),
          bucketReplicationStage, Status.FAILED, null, replicatedCount,
          Collections.emptyMap(), failedDiffs);
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      // Check that the command is moved from EXECUTING commands to the FAILED commands
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask failedIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(failedCommandKey);
      assertNotNull(failedIncrementalReplicationTask);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), failedIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          failedIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), failedIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          failedIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          failedIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          failedIncrementalReplicationTask.getRetryTimes());
      assertNull(failedIncrementalReplicationTask.getRetryDiffs());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }

    OmBucketReplicationInfo failingBucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(bucketReplicationArgs);
    assertEquals(BucketReplicationStatus.FAILING, failingBucketReplicationInfo.getBucketReplicationStatus());
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testCommandFailedWithMismatchCommandInfo(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    long cmdId = commandManager.sendCommand(jobworker1Uuid, command);
    BucketReplicationTaskCommand otherCommand;
    long otherCmdId;
    CommandStatus commandStatus;
    OmBucketReplicationTaskKey pendingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      otherCommand = new BucketReplicationTaskCommand.Builder()
          .setTaskId(HddsIdFactory.getLongId())
          .setReplicationId(omBucketReplicationInfo.getId())
          .setCommandId(HddsIdFactory.getLongId())
          .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
          .setSourceVolume(omBucketReplicationInfo.getVolumeName())
          .setSourceBucket(omBucketReplicationInfo.getBucketName())
          .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .setBucketReplicationStage(bucketReplicationStage)
          .setInitialBatchReplicationTaskCommand(command.getInitialBatchReplicationTaskCommand())
          .build();
      // This command ID is not the one persisted, so task update should not do anything
      otherCmdId = commandManager.sendCommand(jobworker1Uuid, otherCommand);

      commandStatus = createCommandStatus(otherCmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.COMMAND_EXPIRED, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, commandStatus);

      // Check that the command is still in EXECUTING
      assertTrue(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(pendingKey));
      break;
    case INCREMENTAL_REPLICATION:
      otherCommand = new BucketReplicationTaskCommand.Builder()
          .setTaskId(HddsIdFactory.getLongId())
          .setReplicationId(omBucketReplicationInfo.getId())
          .setCommandId(HddsIdFactory.getLongId())
          .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
          .setSourceVolume(omBucketReplicationInfo.getVolumeName())
          .setSourceBucket(omBucketReplicationInfo.getBucketName())
          .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .setBucketReplicationStage(bucketReplicationStage)
          .setIncrementalReplicationTaskCommand(command.getIncrementalReplicationTaskCommand())
          .build();
      // This command ID is not the one persisted, so task update should not do anything
      otherCmdId = commandManager.sendCommand(jobworker1Uuid, otherCommand);

      commandStatus = createCommandStatus(otherCmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
          Status.FAILED, CommandResultCode.COMMAND_EXPIRED, NUM_OF_ENTRIES, Collections.emptyMap(),
          Collections.emptyMap());
      commandManager.processStatusUpdate(mockJobworker1Details, commandStatus);

      // Check that the command is still in EXECUTING
      assertTrue(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(pendingKey));
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }


  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testExecutingCommand(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    long cmdId = commandManager.sendCommand(jobworker1Uuid, command);
    CommandStatus status = createCommandStatus(cmdId, omBucketReplicationInfo.getId(), bucketReplicationStage,
        Status.EXECUTING, null, 0, Collections.emptyMap(), Collections.emptyMap());

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      // This would update the statusUpdateTime
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      OmBatchReplicationTask updatedExecutingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(updatedExecutingBatchReplicationTask);
      assertTrue(updatedExecutingBatchReplicationTask.getModificationTime() >
          executingBatchReplicationTask.getModificationTime());
      assertEquals(executingBatchReplicationTask.getTaskId(), updatedExecutingBatchReplicationTask.getTaskId());
      assertEquals(executingBatchReplicationTask.getCommandId(), updatedExecutingBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(),
          updatedExecutingBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), updatedExecutingBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(),
          updatedExecutingBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(),
          updatedExecutingBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), updatedExecutingBatchReplicationTask.getRetryTimes());
      assertEquals(executingBatchReplicationTask.getRetryKeys(), updatedExecutingBatchReplicationTask.getRetryKeys());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      // This would update the statusUpdateTime
      commandManager.processStatusUpdate(mockJobworker1Details, status);

      OmIncrementalReplicationTask updatedExecutingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(updatedExecutingIncrementalReplicationTask);
      assertTrue(updatedExecutingIncrementalReplicationTask.getModificationTime() >
          executingIncrementalReplicationTask.getModificationTime());
      assertEquals(executingIncrementalReplicationTask.getTaskId(),
          updatedExecutingIncrementalReplicationTask.getTaskId());
      assertEquals(executingIncrementalReplicationTask.getCommandId(),
          updatedExecutingIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          updatedExecutingIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(),
          updatedExecutingIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          updatedExecutingIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          updatedExecutingIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          updatedExecutingIncrementalReplicationTask.getRetryTimes());
      assertEquals(executingIncrementalReplicationTask.getRetryDiffs(),
          updatedExecutingIncrementalReplicationTask.getRetryDiffs());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testExecutingCommandWithMismatchCommandInfo(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    long cmdId = commandManager.sendCommand(jobworker1Uuid, command);

    BucketReplicationTaskCommand otherCommand;
    long otherCmdId;
    CommandStatus commandStatus;
    JobworkerDetails randomJobworker;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      otherCommand = new BucketReplicationTaskCommand.Builder()
          .setTaskId(HddsIdFactory.getLongId())
          .setReplicationId(omBucketReplicationInfo.getId())
          .setCommandId(HddsIdFactory.getLongId())
          .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
          .setSourceVolume(omBucketReplicationInfo.getVolumeName())
          .setSourceBucket(omBucketReplicationInfo.getBucketName())
          .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .setRetryCount(0)
          .setBucketReplicationStage(bucketReplicationStage)
          .setInitialBatchReplicationTaskCommand(command.getInitialBatchReplicationTaskCommand())
          .build();
      // This command ID is not the one persisted, so task update should not do anything
      otherCmdId = commandManager.sendCommand(jobworker1Uuid, otherCommand);

      commandStatus = CommandStatus.newBuilder()
          .setOmServiceId(ozoneManager.getOMServiceId())
          .setCmdId(otherCmdId)
          .setType(Type.bucketReplicationTaskCommand)
          .setStatus(Status.EXECUTING).build();

      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      commandManager.processStatusUpdate(mockJobworker1Details, commandStatus);

      // Task remains unchanged
      OmBatchReplicationTask updatedExecutingTask = metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(updatedExecutingTask);
      assertEquals(executingBatchReplicationTask.getTaskId(), updatedExecutingTask.getTaskId());
      assertEquals(executingBatchReplicationTask.getCommandId(), updatedExecutingTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), updatedExecutingTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), updatedExecutingTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), updatedExecutingTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), updatedExecutingTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), updatedExecutingTask.getRetryTimes());
      assertEquals(executingBatchReplicationTask.getModificationTime(), updatedExecutingTask.getModificationTime());
      assertEquals(executingBatchReplicationTask.getRetryKeys(), updatedExecutingTask.getRetryKeys());

      // Now the command ID is the same, but the jobworker is different
      randomJobworker = MockJobworkerDetails.createJobworkerDetails(UUID.randomUUID().toString());
      commandStatus = CommandStatus.newBuilder()
          .setOmServiceId(ozoneManager.getOMServiceId())
          .setCmdId(cmdId)
          .setType(Type.bucketReplicationTaskCommand)
          .setStatus(Status.EXECUTING).build();
      commandManager.processStatusUpdate(randomJobworker, commandStatus);

      // Task remains unchanged
      updatedExecutingTask = metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(updatedExecutingTask);
      assertEquals(executingBatchReplicationTask.getTaskId(), updatedExecutingTask.getTaskId());
      assertEquals(executingBatchReplicationTask.getCommandId(), updatedExecutingTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), updatedExecutingTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), updatedExecutingTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), updatedExecutingTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), updatedExecutingTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), updatedExecutingTask.getRetryTimes());
      assertEquals(executingBatchReplicationTask.getModificationTime(), updatedExecutingTask.getModificationTime());
      assertEquals(executingBatchReplicationTask.getRetryKeys(), updatedExecutingTask.getRetryKeys());
      break;
    case INCREMENTAL_REPLICATION:
      otherCommand = new BucketReplicationTaskCommand.Builder()
          .setTaskId(HddsIdFactory.getLongId())
          .setReplicationId(omBucketReplicationInfo.getId())
          .setCommandId(HddsIdFactory.getLongId())
          .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
          .setSourceVolume(omBucketReplicationInfo.getVolumeName())
          .setSourceBucket(omBucketReplicationInfo.getBucketName())
          .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
          .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
          .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
          .setRetryCount(0)
          .setBucketReplicationStage(bucketReplicationStage)
          .setIncrementalReplicationTaskCommand(command.getIncrementalReplicationTaskCommand())
          .build();
      // This command ID is not the one persisted, so task update should not do anything
      otherCmdId = commandManager.sendCommand(jobworker1Uuid, otherCommand);

      commandStatus = CommandStatus.newBuilder()
          .setOmServiceId(ozoneManager.getOMServiceId())
          .setCmdId(otherCmdId)
          .setType(Type.bucketReplicationTaskCommand)
          .setStatus(Status.EXECUTING).build();

      OmIncrementalReplicationTask executingIncrementalTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalTask);

      commandManager.processStatusUpdate(mockJobworker1Details, commandStatus);

      // Task remains unchanged
      OmIncrementalReplicationTask updatedIncrementalTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(updatedIncrementalTask);
      assertEquals(executingIncrementalTask.getTaskId(), updatedIncrementalTask.getTaskId());
      assertEquals(executingIncrementalTask.getCommandId(), updatedIncrementalTask.getCommandId());
      assertEquals(executingIncrementalTask.getJobworkerId(), updatedIncrementalTask.getJobworkerId());
      assertEquals(executingIncrementalTask.getDiffToken(), updatedIncrementalTask.getDiffToken());
      assertEquals(executingIncrementalTask.getNumOfEntries(), updatedIncrementalTask.getNumOfEntries());
      assertEquals(executingIncrementalTask.getErrorMessage(), updatedIncrementalTask.getErrorMessage());
      assertEquals(executingIncrementalTask.getRetryTimes(), updatedIncrementalTask.getRetryTimes());
      assertEquals(executingIncrementalTask.getModificationTime(), updatedIncrementalTask.getModificationTime());
      assertEquals(executingIncrementalTask.getRetryDiffs(), updatedIncrementalTask.getRetryDiffs());

      // Now the command ID is the same, but the jobworker is different
      randomJobworker = MockJobworkerDetails.createJobworkerDetails(UUID.randomUUID().toString());
      commandStatus = CommandStatus.newBuilder()
          .setOmServiceId(ozoneManager.getOMServiceId())
          .setCmdId(cmdId)
          .setType(Type.bucketReplicationTaskCommand)
          .setStatus(Status.EXECUTING).build();
      commandManager.processStatusUpdate(randomJobworker, commandStatus);

      // Task remains unchanged
      updatedIncrementalTask = metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(updatedIncrementalTask);
      assertEquals(executingIncrementalTask.getTaskId(), updatedIncrementalTask.getTaskId());
      assertEquals(executingIncrementalTask.getCommandId(), updatedIncrementalTask.getCommandId());
      assertEquals(executingIncrementalTask.getJobworkerId(), updatedIncrementalTask.getJobworkerId());
      assertEquals(executingIncrementalTask.getDiffToken(), updatedIncrementalTask.getDiffToken());
      assertEquals(executingIncrementalTask.getNumOfEntries(), updatedIncrementalTask.getNumOfEntries());
      assertEquals(executingIncrementalTask.getErrorMessage(), updatedIncrementalTask.getErrorMessage());
      assertEquals(executingIncrementalTask.getRetryTimes(), updatedIncrementalTask.getRetryTimes());
      assertEquals(executingIncrementalTask.getModificationTime(), updatedIncrementalTask.getModificationTime());
      assertEquals(executingIncrementalTask.getRetryDiffs(), updatedIncrementalTask.getRetryDiffs());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testStatusUpdateTimeout(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    OmBucketReplicationTaskKey pendingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());

    long cmdId;
    JobworkerCommandInfo commandInfo;
    // Check that the task has been requeued to PENDING task with the same retryCount
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      commandInfo = commandManager.getCommandInfoMaps().get(Type.bucketReplicationTaskCommand).get(cmdId);
      listener.onStatusUpdateTimeout(commandInfo, jobworker1Uuid);

      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask retryBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(pendingKey);
      assertNotNull(retryBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), retryBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), retryBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), retryBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), retryBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), retryBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes() + 1, retryBatchReplicationTask.getRetryTimes());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      commandInfo = commandManager.getCommandInfoMaps().get(Type.bucketReplicationTaskCommand).get(cmdId);
      listener.onStatusUpdateTimeout(commandInfo, jobworker1Uuid);

      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask retryIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(pendingKey);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), retryIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          retryIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), retryIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          retryIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          retryIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes() + 1,
          retryIncrementalReplicationTask.getRetryTimes());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testStatusUpdateTimeoutExceedMaxRetryTimes(
      BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(
        bucketReplicationStage, getMaxRetryCount(bucketReplicationStage));

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());

    OmBucketReplicationTaskKey failedKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.FAILED.name(), command.getTaskId());

    long cmdId;
    JobworkerCommandInfo commandInfo;
    // Check that the task has been requeued to PENDING task with the same retryCount
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask executingBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(executingKey);
      assertNotNull(executingBatchReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      commandInfo = commandManager.getCommandInfoMaps().get(Type.bucketReplicationTaskCommand).get(cmdId);
      listener.onStatusUpdateTimeout(commandInfo, jobworker1Uuid);

      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      OmBatchReplicationTask failedBatchReplicationTask =
          metadataManager.getBatchReplicationTaskTable().get(failedKey);
      assertNotNull(failedBatchReplicationTask);
      assertEquals(executingBatchReplicationTask.getCommandId(), failedBatchReplicationTask.getCommandId());
      assertEquals(executingBatchReplicationTask.getJobworkerId(), failedBatchReplicationTask.getJobworkerId());
      assertEquals(executingBatchReplicationTask.getStartKey(), failedBatchReplicationTask.getStartKey());
      assertEquals(executingBatchReplicationTask.getNumOfEntries(), failedBatchReplicationTask.getNumOfEntries());
      assertEquals(executingBatchReplicationTask.getErrorMessage(), failedBatchReplicationTask.getErrorMessage());
      assertEquals(executingBatchReplicationTask.getRetryTimes(), failedBatchReplicationTask.getRetryTimes());
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask executingIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(executingKey);
      assertNotNull(executingIncrementalReplicationTask);

      cmdId = commandManager.sendCommand(jobworker1Uuid, command);
      commandInfo = commandManager.getCommandInfoMaps().get(Type.bucketReplicationTaskCommand).get(cmdId);
      listener.onStatusUpdateTimeout(commandInfo, jobworker1Uuid);

      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      OmIncrementalReplicationTask failedIncrementalReplicationTask =
          metadataManager.getIncrementalReplicationTaskTable().get(failedKey);
      assertEquals(executingIncrementalReplicationTask.getCommandId(), failedIncrementalReplicationTask.getCommandId());
      assertEquals(executingIncrementalReplicationTask.getJobworkerId(),
          failedIncrementalReplicationTask.getJobworkerId());
      assertEquals(executingIncrementalReplicationTask.getDiffToken(), failedIncrementalReplicationTask.getDiffToken());
      assertEquals(executingIncrementalReplicationTask.getNumOfEntries(),
          failedIncrementalReplicationTask.getNumOfEntries());
      assertEquals(executingIncrementalReplicationTask.getErrorMessage(),
          failedIncrementalReplicationTask.getErrorMessage());
      assertEquals(executingIncrementalReplicationTask.getRetryTimes(),
          failedIncrementalReplicationTask.getRetryTimes());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testCommandFromOldTermIsIgnored(BucketReplicationStage bucketReplicationStage) throws Exception {
    setupBucketReplicationInfo(bucketReplicationStage);
    BucketReplicationTaskCommand command = getBucketReplicationTaskCommand(bucketReplicationStage, 0);

    OmBucketReplicationTaskKey executingKey = persistTaskToDB(command, Status.EXECUTING.name());
    OmBucketReplicationTaskKey pendingKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), Status.PENDING.name(), command.getTaskId());

    long cmdId = commandManager.sendCommand(jobworker1Uuid, command);
    JobworkerCommandInfo commandInfo = commandManager.getCommandInfoMaps().get(Type.bucketReplicationTaskCommand)
        .get(cmdId);
    // Simulate a command dropped on a leadership change, i.e. sent by this OM in an older term
    command.setTerm(command.getTerm() - 1);
    listener.onStatusUpdateTimeout(commandInfo, jobworker1Uuid);

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      assertTrue(metadataManager.getBatchReplicationTaskTable().isExist(executingKey));
      assertFalse(metadataManager.getBatchReplicationTaskTable().isExist(pendingKey));
      break;
    case INCREMENTAL_REPLICATION:
      assertTrue(metadataManager.getIncrementalReplicationTaskTable().isExist(executingKey));
      assertFalse(metadataManager.getIncrementalReplicationTaskTable().isExist(pendingKey));
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
    commandManager.cleanupCommandsById(Type.bucketReplicationTaskCommand, Collections.singletonList(cmdId));
  }

  private void setupBucketReplicationInfo(BucketReplicationStage bucketReplicationStage) {
    metadataManager.getBucketReplicationInfoTable()
        .addCacheEntry(new CacheKey<>(bucketReplicationKey),
            CacheValue.get(TRANSACTION_LOG_INDEX.getAndIncrement(),
                omBucketReplicationInfo.toBuilder().setBucketReplicationStage(bucketReplicationStage).build()));
  }

  private BucketReplicationTaskCommand getBucketReplicationTaskCommand(
      BucketReplicationStage bucketReplicationStage, int retryCount) {
    BucketReplicationTaskCommand.Builder command = new BucketReplicationTaskCommand.Builder()
        .setTaskId(HddsIdFactory.getLongId())
        .setReplicationId(omBucketReplicationInfo.getId())
        .setCommandId(HddsIdFactory.getLongId())
        .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
        .setSourceVolume(omBucketReplicationInfo.getVolumeName())
        .setSourceBucket(omBucketReplicationInfo.getBucketName())
        .setTargetOmServiceId(omBucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(omBucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(omBucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStage(bucketReplicationStage)
        .setRetryCount(retryCount);

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand =
          new InitialBatchReplicationTaskCommand.Builder()
              .setSourceSnapshot(SOURCE_SNAPSHOT)
              .setSnapshotKeyPrefix(SNAPSHOT_KEY_PREFIX)
              .setStartKey(START_KEY)
              .setNumOfEntries(NUM_OF_ENTRIES).build();
      command.setInitialBatchReplicationTaskCommand(initialBatchReplicationTaskCommand);
      break;
    case INCREMENTAL_REPLICATION:
      IncrementalReplicationTaskCommand incrementalReplicationTaskCommand =
          new IncrementalReplicationTaskCommand.Builder()
              .setFromSnapshot(SOURCE_SNAPSHOT)
              .setToSnapshot(TO_SNAPSHOT)
              .setToken(START_TOKEN)
              .setPageSize(NUM_OF_ENTRIES)
              .setForceFullDiff(false)
              .setDisableNativeDiff(false)
              .build();
      command.setIncrementalReplicationTaskCommand(incrementalReplicationTaskCommand);
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
    return command.build();
  }

  private OmBucketReplicationTaskKey persistTaskToDB(
      BucketReplicationTaskCommand bucketReplicationTaskCommand, String commandStatus) throws IOException {
    long modificationTime = Time.now();
    OmBucketReplicationTaskKey taskKey =
        new OmBucketReplicationTaskKey(omBucketReplicationInfo.getId(), commandStatus,
            bucketReplicationTaskCommand.getTaskId());
    switch (bucketReplicationTaskCommand.getBucketReplicationStage()) {
    case BATCH_REPLICATION:
      OmBatchReplicationTask batchReplicationTask =
          OmBatchReplicationTask.newBuilder()
              .setTaskId(bucketReplicationTaskCommand.getTaskId())
              .setCommandId(bucketReplicationTaskCommand.getId())
              .setJobworkerId(jobworker1Uuid)
              .setStartKey(bucketReplicationTaskCommand.getInitialBatchReplicationTaskCommand().getStartKey())
              .setNumOfEntries(bucketReplicationTaskCommand.getInitialBatchReplicationTaskCommand().getNumOfEntries())
              .setRetryTimes(bucketReplicationTaskCommand.getRetryCount())
              .setModificationTime(modificationTime)
          .build();
      metadataManager.getBatchReplicationTaskTable().put(taskKey, batchReplicationTask);
      assertTrue(metadataManager.getBatchReplicationTaskTable().isExist(taskKey));
      break;
    case INCREMENTAL_REPLICATION:
      OmIncrementalReplicationTask incrementalReplicationTask =
          OmIncrementalReplicationTask.newBuilder()
              .setTaskId(bucketReplicationTaskCommand.getTaskId())
              .setCommandId(bucketReplicationTaskCommand.getId())
              .setJobworkerId(jobworker1Uuid)
              .setDiffToken(bucketReplicationTaskCommand.getIncrementalReplicationTaskCommand().getToken())
              .setNumOfEntries(bucketReplicationTaskCommand.getIncrementalReplicationTaskCommand().getPageSize())
              .setRetryTimes(bucketReplicationTaskCommand.getRetryCount())
              .setModificationTime(modificationTime)
          .build();
      metadataManager.getIncrementalReplicationTaskTable().put(taskKey, incrementalReplicationTask);
      assertTrue(metadataManager.getIncrementalReplicationTaskTable().isExist(taskKey));
      break;
    case LIVE_REPLICATION:
    default:
      fail("The replication stage" + omBucketReplicationInfo.getBucketReplicationStage() + " is not supported yet");
    }
    return taskKey;
  }

  private int getMaxRetryCount(BucketReplicationStage bucketReplicationStage) {
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      return batchReplicationMaxRetryCount;
    case INCREMENTAL_REPLICATION:
      return incrementalReplicationMaxRetryCount;
    default:
      fail("The replication stage" + omBucketReplicationInfo.getBucketReplicationStage() + " is not supported yet");
      return -1;
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private CommandStatus createCommandStatus(long cmdId, String replicationId,
      BucketReplicationStage bucketReplicationStage, CommandStatus.Status status,
      CommandResultCode resultCode, int replicatedCount, Map<String, CommandResultCode> failedKeys,
      Map<DiffReportEntryProto, CommandResultCode> failedDiffs) {

    BucketReplicationTaskResultsProto.Builder resultsBuilder =
        BucketReplicationTaskResultsProto.newBuilder().setTaskId(HddsIdFactory.getLongId())
            .setReplicationId(replicationId)
            .setBucketReplicationStage(bucketReplicationStage.toProto());
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      InitialBatchReplicationResultsProto.Builder initialBatchReplicationResultsBuilder =
          InitialBatchReplicationResultsProto.newBuilder()
              .setReplicatedKeyCount(replicatedCount);
      for (Map.Entry<String, CommandResultCode> failedKey : failedKeys.entrySet()) {
        BatchReplicationKeyResult result = BatchReplicationKeyResult.newBuilder().setKeyName(failedKey.getKey())
            .setResultCode(failedKey.getValue())
            .build();
        initialBatchReplicationResultsBuilder.addFailedKeys(result);
      }
      resultsBuilder.setInitialBatchReplicationResults(initialBatchReplicationResultsBuilder.build());
      break;
    case INCREMENTAL_REPLICATION:
      IncrementalReplicationResultsProto.Builder incrementalReplicationResultsBuilder =
          IncrementalReplicationResultsProto.newBuilder()
              .setReplicatedDiffCount(replicatedCount);
      for (Map.Entry<DiffReportEntryProto, CommandResultCode> failedDiff : failedDiffs.entrySet()) {
        IncrementalReplicationKeyResult result = IncrementalReplicationKeyResult.newBuilder()
            .setDiffEntry(failedDiff.getKey())
            .setResultCode(failedDiff.getValue())
            .build();
        incrementalReplicationResultsBuilder.addFailedDiffs(result);
      }
      resultsBuilder.setIncrementalReplicationResults(incrementalReplicationResultsBuilder.build());
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    CommandExecutionResultsProto executionResults = CommandExecutionResultsProto.newBuilder()
        .setBucketReplicationTaskResults(resultsBuilder.build())
        .build();

    CommandStatus.Builder builder = CommandStatus.newBuilder()
        .setOmServiceId(ozoneManager.getOMServiceId())
        .setCmdId(cmdId)
        .setType(Type.bucketReplicationTaskCommand)
        .setStatus(status)
        .setExecutionResults(executionResults);
    if (resultCode != null) {
      builder.setResultCode(resultCode);
    }
    return builder.build();
  }
}
