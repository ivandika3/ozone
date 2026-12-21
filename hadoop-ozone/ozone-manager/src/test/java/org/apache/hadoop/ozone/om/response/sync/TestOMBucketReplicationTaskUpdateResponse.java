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

package org.apache.hadoop.ozone.om.response.sync;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.HddsIdFactory;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandStatus;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskUpdateResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Type;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for {@link OMBucketReplicationTaskUpdateResponse}.
 */
public class TestOMBucketReplicationTaskUpdateResponse {

  @TempDir
  private Path folder;

  private OMMetadataManager omMetadataManager;
  private BatchOperation batchOperation;

  public static Stream<Arguments> replicationStage() {
    return Stream.of(
        arguments(BucketReplicationStage.BATCH_REPLICATION),
        arguments(BucketReplicationStage.INCREMENTAL_REPLICATION)
    );
  }

  @BeforeEach
  public void setup() throws Exception {
    OzoneConfiguration ozoneConfiguration = new OzoneConfiguration();
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS,
        folder.toAbsolutePath().toString());
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, null);
    batchOperation = omMetadataManager.getStore().initBatchOperation();
  }

  @AfterEach
  public void tearDown() {
    if (batchOperation != null) {
      batchOperation.close();
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  public void testAddToDBBatch(BucketReplicationStage bucketReplicationStage) throws Exception {
    String bucketReplicationId = UUID.randomUUID().toString();
    List<OmBucketReplicationTaskKey> deletedCommandKeys = new ArrayList<>();

    List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>>
        batchReplicationTasks = new ArrayList<>();
    List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>>
        incrementalReplicationTasks = new ArrayList<>();
    final int numOfTasks = 5;
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (long i = 1; i <= numOfTasks; i++) {
        long taskId = HddsIdFactory.getLongId();
        OmBucketReplicationTaskKey pendingTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, CommandStatus.Status.PENDING.name(), taskId);
        OmBatchReplicationTask omBatchReplicationTask =
            OmBatchReplicationTask.newBuilder()
                .setTaskId(taskId)
                .setCommandId(HddsIdFactory.getLongId())
                .setStartKey(String.valueOf(i))
                .setNumOfEntries(10)
                .setRetryTimes(0)
                .setModificationTime(Time.now())
                .build();
        omMetadataManager.getBatchReplicationTaskTable().put(pendingTaskKey, omBatchReplicationTask);
        deletedCommandKeys.add(pendingTaskKey);

        OmBucketReplicationTaskKey executingTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, CommandStatus.Status.EXECUTING.name(), taskId);
        batchReplicationTasks.add(Pair.of(executingTaskKey, omBatchReplicationTask));
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (long i = 1; i <= numOfTasks; i++) {
        long taskId = HddsIdFactory.getLongId();
        OmBucketReplicationTaskKey pendingTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, CommandStatus.Status.PENDING.name(), taskId);
        OmIncrementalReplicationTask omIncrementalReplicationTask =
            OmIncrementalReplicationTask.newBuilder()
                .setTaskId(taskId)
                .setCommandId(HddsIdFactory.getLongId())
                .setDiffToken(String.valueOf(i))
                .setNumOfEntries(10)
                .setRetryTimes(0)
                .setModificationTime(Time.now())
                .build();
        omMetadataManager.getIncrementalReplicationTaskTable().put(pendingTaskKey,
            omIncrementalReplicationTask);
        deletedCommandKeys.add(pendingTaskKey);

        OmBucketReplicationTaskKey executingTaskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, CommandStatus.Status.EXECUTING.name(), taskId);
        incrementalReplicationTasks.add(Pair.of(executingTaskKey, omIncrementalReplicationTask));
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }

    OMBucketReplicationTaskUpdateResponse omBucketReplicationTaskUpdateResponse =
        new OMBucketReplicationTaskUpdateResponse(
            OMResponse.newBuilder()
                .setCmdType(Type.BucketReplicationTaskUpdate)
                .setStatus(Status.OK)
                .setBucketReplicationTaskUpdateResponse(
                    BucketReplicationTaskUpdateResponse.newBuilder()
                        .setStatus(true).build()
                ).build(), bucketReplicationStage, bucketReplicationId, deletedCommandKeys,
            batchReplicationTasks, incrementalReplicationTasks
        );

    omBucketReplicationTaskUpdateResponse.checkAndUpdateDB(omMetadataManager, batchOperation);

    // Do manual commit and see whether addToBatch is successful or not.
    omMetadataManager.getStore().commitBatchOperation(batchOperation);

    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      assertEquals(numOfTasks, omMetadataManager.countRowsInTable(
          omMetadataManager.getBatchReplicationTaskTable()));
      for (OmBucketReplicationTaskKey deletedCommandKey : deletedCommandKeys) {
        assertFalse(omMetadataManager.getBatchReplicationTaskTable().isExist(deletedCommandKey));
      }
      for (Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask> batchReplicationTaskPair :
          batchReplicationTasks) {
        assertTrue(omMetadataManager.getBatchReplicationTaskTable().isExist(
            batchReplicationTaskPair.getKey()));
      }
      assertEquals(0,
          omMetadataManager.listBatchReplicationTasks(bucketReplicationId,
              CommandStatus.Status.PENDING.name(), Integer.MAX_VALUE).size());
      assertEquals(numOfTasks,
          omMetadataManager.listBatchReplicationTasks(bucketReplicationId,
              CommandStatus.Status.EXECUTING.name(), Integer.MAX_VALUE).size());
      break;
    case INCREMENTAL_REPLICATION:
      assertEquals(numOfTasks, omMetadataManager.countRowsInTable(
          omMetadataManager.getIncrementalReplicationTaskTable()));
      for (OmBucketReplicationTaskKey deletedCommandKey : deletedCommandKeys) {
        assertFalse(omMetadataManager.getIncrementalReplicationTaskTable().isExist(deletedCommandKey));
      }
      for (Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask> incrementalReplicationTaskPair :
          incrementalReplicationTasks) {
        assertTrue(omMetadataManager.getIncrementalReplicationTaskTable().isExist(
            incrementalReplicationTaskPair.getKey()));
      }
      assertEquals(0,
          omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId,
              CommandStatus.Status.PENDING.name(), Integer.MAX_VALUE).size());
      assertEquals(numOfTasks,
          omMetadataManager.listIncrementalReplicationTasks(bucketReplicationId,
              CommandStatus.Status.EXECUTING.name(), Integer.MAX_VALUE).size());
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }
  }
}
