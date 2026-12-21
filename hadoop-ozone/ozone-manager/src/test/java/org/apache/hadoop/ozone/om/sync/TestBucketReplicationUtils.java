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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableSet;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.utils.UniqueId;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneAcl.AclScope;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmMetadataManagerImpl;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.ha.OMServiceManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationTaskStatus.TaskStatus;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for {@link BucketReplicationUtils}.
 */
public class TestBucketReplicationUtils {

  @TempDir
  private Path folder;

  private OMMetadataManager omMetadataManager;
  private BucketReplicationManager bucketReplicationManager;

  public static Stream<Arguments> replicationStage() {
    return Stream.of(
        arguments(BucketReplicationStage.BATCH_REPLICATION),
        arguments(BucketReplicationStage.INCREMENTAL_REPLICATION)
    );
  }

  @BeforeEach
  public void setup() throws Exception {
    OzoneManager ozoneManager = mock(OzoneManager.class);
    OzoneConfiguration ozoneConfiguration = new OzoneConfiguration();
    ozoneConfiguration.set(OMConfigKeys.OZONE_OM_DB_DIRS, folder.toAbsolutePath().toString());
    when(ozoneManager.getConfiguration()).thenReturn(ozoneConfiguration);
    omMetadataManager = new OmMetadataManagerImpl(ozoneConfiguration, ozoneManager);
    when(ozoneManager.getMetadataManager()).thenReturn(omMetadataManager);
    bucketReplicationManager = new BucketReplicationManagerImpl(ozoneManager, new OMServiceManager());
  }

  @AfterEach
  public void stop() throws Exception {
    omMetadataManager.stop();
  }

  @Test
  void testContainsWritableAcl() {
    List<OzoneAcl> writableAcls = Arrays.asList(
        OzoneAcl.of(ACLIdentityType.USER, "writeUserAcl", AclScope.ACCESS, ACLType.WRITE),
        OzoneAcl.of(ACLIdentityType.GROUP, "writeGroupAcl", AclScope.ACCESS, ACLType.WRITE),
        OzoneAcl.of(ACLIdentityType.USER, "writeUserAcl", AclScope.ACCESS, ACLType.WRITE_ACL),
        OzoneAcl.of(ACLIdentityType.GROUP, "writeGroupAcl", AclScope.ACCESS, ACLType.WRITE_ACL),
        OzoneAcl.of(ACLIdentityType.USER, "createUserAcl", AclScope.ACCESS, ACLType.CREATE),
        OzoneAcl.of(ACLIdentityType.GROUP, "createGroupAcl", AclScope.ACCESS, ACLType.CREATE),
        OzoneAcl.of(ACLIdentityType.USER, "deleteUserAcl", AclScope.ACCESS, ACLType.DELETE),
        OzoneAcl.of(ACLIdentityType.GROUP, "deleteGroupAcl", AclScope.ACCESS, ACLType.DELETE),
        OzoneAcl.of(ACLIdentityType.USER, "allUserAcl", AclScope.ACCESS, ACLType.ALL),
        OzoneAcl.of(ACLIdentityType.GROUP, "allGroupAcl", AclScope.ACCESS, ACLType.ALL)
    );

    for (OzoneAcl writeableAcl : writableAcls) {
      assertTrue(BucketReplicationUtils.containsWritableAcl(writeableAcl));
    }

    List<OzoneAcl> nonWritableAcls = Arrays.asList(
        OzoneAcl.of(ACLIdentityType.USER, "readUserAcl", AclScope.ACCESS, ACLType.READ),
        OzoneAcl.of(ACLIdentityType.GROUP, "readGroupAcl", AclScope.ACCESS, ACLType.READ),
        OzoneAcl.of(ACLIdentityType.USER, "listUserAcl", AclScope.ACCESS, ACLType.LIST),
        OzoneAcl.of(ACLIdentityType.GROUP, "listGroupAcl", AclScope.ACCESS, ACLType.LIST),
        OzoneAcl.of(ACLIdentityType.USER, "noneUserAcl", AclScope.ACCESS, ACLType.NONE),
        OzoneAcl.of(ACLIdentityType.GROUP, "noneGroupAcl", AclScope.ACCESS, ACLType.NONE)
    );

    for (OzoneAcl nonWritableAcl : nonWritableAcls) {
      assertFalse(BucketReplicationUtils.containsWritableAcl(nonWritableAcl));
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testHasOutstandingTasks(BucketReplicationStage bucketReplicationStage) throws Exception {
    String bucketReplicationId = UUID.randomUUID().toString();
    final int numOfTasks = 7;

    for (TaskStatus status : TaskStatus.values()) {
      assertFalse(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager,
          bucketReplicationId, bucketReplicationStage, ImmutableSet.of(status)));
    }
    assertFalse(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager,
        bucketReplicationId, bucketReplicationStage, new HashSet<>(Arrays.asList(TaskStatus.values()))));

    addReplicationTaskToDB(bucketReplicationId, bucketReplicationStage, TaskStatus.EXECUTING.name(), numOfTasks);

    assertTrue(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager, bucketReplicationId,
        bucketReplicationStage, ImmutableSet.of(TaskStatus.EXECUTING)));
    assertTrue(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager, bucketReplicationId,
        bucketReplicationStage, ImmutableSet.of(TaskStatus.EXECUTING, TaskStatus.PENDING)));

    addReplicationTaskToDB(bucketReplicationId, bucketReplicationStage, TaskStatus.PENDING.name(), numOfTasks);
    assertTrue(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager, bucketReplicationId,
        bucketReplicationStage, ImmutableSet.of(TaskStatus.EXECUTING, TaskStatus.PENDING)));

    assertFalse(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager, bucketReplicationId,
        bucketReplicationStage, ImmutableSet.of(TaskStatus.SUCCEEDED)));

    clearReplicationTaskTable(bucketReplicationStage);

    for (TaskStatus status : TaskStatus.values()) {
      assertFalse(BucketReplicationUtils.hasOutstandingTasks(bucketReplicationManager,
          bucketReplicationId, bucketReplicationStage, ImmutableSet.of(status)));
    }
  }

  @ParameterizedTest
  @MethodSource("replicationStage")
  void testIsReplicationStageFinished(BucketReplicationStage bucketReplicationStage) throws Exception {
    String bucketReplicationId = UUID.randomUUID().toString();
    final int numOfTasks = 3;

    assertTrue(BucketReplicationUtils.isReplicationStageFinished(bucketReplicationManager,
        bucketReplicationStage, bucketReplicationId));

    addReplicationTaskToDB(bucketReplicationId, bucketReplicationStage, TaskStatus.PENDING.name(), numOfTasks);
    assertFalse(BucketReplicationUtils.isReplicationStageFinished(bucketReplicationManager,
        bucketReplicationStage, bucketReplicationId));

    addReplicationTaskToDB(bucketReplicationId, bucketReplicationStage, TaskStatus.EXECUTING.name(), numOfTasks);
    assertFalse(BucketReplicationUtils.isReplicationStageFinished(bucketReplicationManager,
        bucketReplicationStage, bucketReplicationId));

    addReplicationTaskToDB(bucketReplicationId, bucketReplicationStage, TaskStatus.FAILED.name(), numOfTasks);
    assertFalse(BucketReplicationUtils.isReplicationStageFinished(bucketReplicationManager,
        bucketReplicationStage, bucketReplicationId));

    clearReplicationTaskTable(bucketReplicationStage);

    assertTrue(BucketReplicationUtils.isReplicationStageFinished(bucketReplicationManager,
        bucketReplicationStage, bucketReplicationId));
  }

  private void addReplicationTaskToDB(String bucketReplicationId, BucketReplicationStage bucketReplicationStage,
      String taskStatus, int numOfTasks) throws Exception {
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      for (int i = 0; i < numOfTasks; i++) {
        OmBatchReplicationTask omBatchReplicationTask = OmBatchReplicationTask.newBuilder()
            .setTaskId(UniqueId.next())
            .setCommandId(UniqueId.next())
            .setStartKey(String.valueOf(i))
            .setNumOfEntries(10)
            .setRetryTimes(0)
            .setModificationTime(Time.now())
            .build();
        OmBucketReplicationTaskKey taskKey =
            new OmBucketReplicationTaskKey(bucketReplicationId, taskStatus, omBatchReplicationTask.getTaskId());
        omMetadataManager.getBatchReplicationTaskTable().put(taskKey, omBatchReplicationTask);
      }
      break;
    case INCREMENTAL_REPLICATION:
      for (int i = 0; i < numOfTasks; i++) {
        OmIncrementalReplicationTask omIncrementalReplicationTask = OmIncrementalReplicationTask.newBuilder()
            .setTaskId(UniqueId.next())
            .setCommandId(UniqueId.next())
            .setDiffToken(String.valueOf(i))
            .setNumOfEntries(10)
            .setRetryTimes(0)
            .setModificationTime(Time.now())
            .build();
        OmBucketReplicationTaskKey taskKey = new OmBucketReplicationTaskKey(bucketReplicationId, taskStatus,
            omIncrementalReplicationTask.getTaskId());
        omMetadataManager.getIncrementalReplicationTaskTable().put(taskKey, omIncrementalReplicationTask);
      }
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }
  }

  private void clearReplicationTaskTable(BucketReplicationStage bucketReplicationStage) throws Exception {
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      clearTable(omMetadataManager.getBatchReplicationTaskTable());
      break;
    case INCREMENTAL_REPLICATION:
      clearTable(omMetadataManager.getIncrementalReplicationTaskTable());
      break;
    case LIVE_REPLICATION:
    default:
      fail("Unsupported replication stage " + bucketReplicationStage);
    }
  }

  private static <T> void clearTable(Table<OmBucketReplicationTaskKey, T> table) throws Exception {
    try (Table.KeyValueIterator<OmBucketReplicationTaskKey, T> iterator = table.iterator()) {
      while (iterator.hasNext()) {
        table.delete(iterator.next().getKey());
      }
    }
  }
}
