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

package org.apache.hadoop.ozone.jobworker;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.ONE;
import static org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor.THREE;
import static org.apache.hadoop.hdds.security.SecurityConfig.OZONE_TEST_AUTHORIZATION_ENABLED;
import static org.apache.hadoop.ozone.OzoneAcl.AclScope.ACCESS;
import static org.apache.hadoop.ozone.OzoneAcl.AclScope.DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ACL_AUTHORIZER_CLASS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ACL_AUTHORIZER_CLASS_NATIVE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_ACL_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SERVICE_IDS_KEY;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType.GROUP;
import static org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLIdentityType.USER;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.CANCELLED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.DONE;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.FAILED;
import static org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse.JobStatus.REJECTED;
import static org.apache.ozone.test.LambdaTestUtils.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.HddsIdFactory;
import org.apache.hadoop.hdds.client.OzoneQuota;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.JobworkerDetails;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BatchReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.BucketReplicationTaskResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandExecutionResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.CommandResultCode;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationKeyResult;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.IncrementalReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.InitialBatchReplicationResultsProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.OMJobworkerCommandProto.Type;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.BucketReplicationStageProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto.DiffTypeProto;
import org.apache.hadoop.ozone.JobworkerService;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.OzoneKey;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.OzoneSnapshot;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.BucketReplicationTaskCommandHandler;
import org.apache.hadoop.ozone.jobworker.commands.IncrementalReplicationTaskCommand;
import org.apache.hadoop.ozone.jobworker.commands.InitialBatchReplicationTaskCommand;
import org.apache.hadoop.ozone.om.OmSnapshotManager;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.QuotaUtil;
import org.apache.hadoop.ozone.om.helpers.SnapshotDiffJob;
import org.apache.hadoop.ozone.om.helpers.SnapshotInfo.SnapshotStatus;
import org.apache.hadoop.ozone.om.jobworker.command.JobworkerCommandInfo;
import org.apache.hadoop.ozone.om.jobworker.command.JobworkerCommandListener;
import org.apache.hadoop.ozone.om.jobworker.command.OMJobworkerCommandManager;
import org.apache.hadoop.ozone.om.snapshot.PersistentMap;
import org.apache.hadoop.ozone.om.sync.BucketReplicationService;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.security.acl.OzoneObj.ResourceType;
import org.apache.hadoop.ozone.security.acl.OzoneObj.StoreType;
import org.apache.hadoop.ozone.security.acl.OzoneObjInfo;
import org.apache.hadoop.ozone.snapshot.SnapshotDiffResponse;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.OzoneTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Integration tests for Jobworker bucket replication functionality with HA clusters.
 * The commands are sent directly through the source OM leader to a jobworker that replicates
 * from the source cluster to a separate target cluster.
 */
@Timeout(600)
public class TestJobworkerBucketReplicationTaskWithHA extends OzoneTestBase {

  private static final Logger LOG = LoggerFactory.getLogger(TestJobworkerBucketReplicationTaskWithHA.class);

  private static MiniOzoneHAClusterImpl sourceCluster;
  private static MiniOzoneHAClusterImpl targetCluster;

  private static OzoneClient sourceClusterClient = null;
  private static OzoneClient targetClusterClient = null;

  private static JobworkerService jobworker;

  private static final String SOURCE_OM_SERVICE_ID = "source-om-service";
  private static final String TARGET_OM_SERVICE_ID = "target-om-service";

  private static final Map<String, String> DEFAULT_METADATA = ImmutableMap.of(
      "key1", "value1", "key2", "value2");
  private static final Map<String, String> DEFAULT_TAGS = ImmutableMap.of(
      "tagKey1", "tagValue1", "tagKey2", "tagValue2");

  private static final ReplicationConfig DEFAULT_REPLICATION_CONFIG =
      RatisReplicationConfig.getInstance(THREE);

  private static final BucketLayout DEFAULT_BUCKET_LAYOUT = BucketLayout.LEGACY;

  private static final int NUM_OF_OMS_PER_SERVICE = 3;

  // This is the admin user that will be used to start the OM, SCM, and DN
  // (OM will add the starter user as admin, see OzoneAdmins#getOzoneAdminsFromConfig)
  private static final String ADMIN_USER = "adminuser";
  private static final UserGroupInformation ADMIN_USER_UGI = UserGroupInformation
      .createUserForTesting(ADMIN_USER,  new String[] {"admingroup"});

  // This the UGI that will be used for Jobworker. It is different from the OM admin user
  // since we want to test what happens if there are PERMISSION_DENIED.
  private static UserGroupInformation jobworkerUgi;

  @BeforeAll
  public static void init() throws Exception {
    OzoneConfiguration sourceClusterConf = new OzoneConfiguration();
    OzoneConfiguration targetClusterConf = new OzoneConfiguration();

    jobworkerUgi = UserGroupInformation.getCurrentUser();

    for (OzoneConfiguration conf : Arrays.asList(sourceClusterConf, targetClusterConf)) {
      conf.setBoolean(OZONE_TEST_AUTHORIZATION_ENABLED, true);
      conf.setBoolean(OZONE_ACL_ENABLED, true);
      conf.set(OZONE_ACL_AUTHORIZER_CLASS, OZONE_ACL_AUTHORIZER_CLASS_NATIVE);
    }

    targetCluster = ADMIN_USER_UGI.doAs(
        (PrivilegedExceptionAction<MiniOzoneHAClusterImpl>) () -> {
          MiniOzoneHAClusterImpl cluster = MiniOzoneCluster.newHABuilder(targetClusterConf)
              .setSCMServiceId("target-scm-service")
              .setOMServiceId(TARGET_OM_SERVICE_ID)
              .setNumOfOzoneManagers(NUM_OF_OMS_PER_SERVICE)
              .build();
          cluster.waitForClusterToBeReady();
          return cluster;
        });
    targetClusterClient = ADMIN_USER_UGI.doAs(
        (PrivilegedExceptionAction<OzoneClient>) () -> OzoneClientFactory.getRpcClient(
            TARGET_OM_SERVICE_ID, targetCluster.getConf()));

    // Only the source cluster OMs send the bucket replication commands to the jobworker
    sourceClusterConf.setBoolean("ozone.om.jobworker.service.enabled", true);
    sourceClusterConf.setInt("ozone.om.jobworker.grpc.port", 0);
    sourceCluster = ADMIN_USER_UGI.doAs(
        (PrivilegedExceptionAction<MiniOzoneHAClusterImpl>) () -> {
          MiniOzoneHAClusterImpl cluster = MiniOzoneCluster.newHABuilder(sourceClusterConf)
              .setSCMServiceId("source-scm-service")
              .setOMServiceId(SOURCE_OM_SERVICE_ID)
              .setNumOfOzoneManagers(NUM_OF_OMS_PER_SERVICE)
              .build();
          cluster.waitForClusterToBeReady();
          return cluster;
        });
    sourceClusterClient = ADMIN_USER_UGI.doAs(
        (PrivilegedExceptionAction<OzoneClient>) () -> OzoneClientFactory.getRpcClient(
            SOURCE_OM_SERVICE_ID, sourceCluster.getConf()));

    // Suspend the bucket replication service so that there are no coordinators created which might cause
    // tests to be flaky
    for (OzoneManager sourceOzoneManager : sourceCluster.getOzoneManagersList()) {
      ((BucketReplicationService) sourceOzoneManager.getBucketReplicationManager().getBucketReplicationService())
          .suspend();
    }

    // The jobworker registers with the source OM service and needs to know both the source and target
    // OM services to create the clients used for the replication
    OzoneConfiguration jobworkerConf = new OzoneConfiguration(sourceCluster.getConf());
    for (Map.Entry<String, String> entry : targetCluster.getConf()) {
      if (entry.getKey().contains(TARGET_OM_SERVICE_ID)) {
        jobworkerConf.set(entry.getKey(), entry.getValue());
      }
    }
    jobworkerConf.set(OZONE_OM_SERVICE_IDS_KEY, SOURCE_OM_SERVICE_ID + "," + TARGET_OM_SERVICE_ID);
    for (OzoneManager om : sourceCluster.getOzoneManagersList()) {
      jobworkerConf.setInt("ozone.om.jobworker.grpc.port." + om.getOMServiceId() + "." + om.getOMNodeId(),
          om.getJobworkerGrpcPort());
    }
    jobworkerConf.set(JobworkerConfiguration.OZONE_JOBWORKER_OM_SERVICE_IDS_KEY, SOURCE_OM_SERVICE_ID);
    jobworkerConf.set("ozone.jobworker.heartbeat.interval", "1s");
    jobworkerConf.set("ozone.jobworker.command.status.report.interval", "1s");

    // The jobworker is started with the current user, which is not the OM admin user
    jobworker = new JobworkerService(new String[0]);
    jobworker.start(jobworkerConf);
    UUID jobworkerUuid = jobworker.getJobworkerDetails().getUuid();
    for (OzoneManager om : sourceCluster.getOzoneManagersList()) {
      GenericTestUtils.waitFor(() -> om.getJobworkerNodemanager().isJobworkerNodeRegistered(jobworkerUuid),
          100, 60_000);
    }
  }

  @AfterAll
  static void tearDown() throws IOException {
    if (jobworker != null) {
      jobworker.stop();
      jobworker.join();
    }
    if (sourceClusterClient != null) {
      sourceClusterClient.close();
    }
    if (targetClusterClient != null) {
      targetClusterClient.close();
    }
    if (sourceCluster != null) {
      sourceCluster.shutdown();
    }
    if (targetCluster != null) {
      targetCluster.shutdown();
    }
  }

  @Test
  void testInitialBatchReplication() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    final Map<String, OzoneKey> expectedReplicatedKeys = new HashMap<>();
    for (int i = 1; i <= 100; i++) {
      OzoneKey key = createFileKey(sourceBucket, "key-" + i);
      expectedReplicatedKeys.put(key.getName(), key);
    }

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    final String snapshotKeyPrefix = OmSnapshotManager.getSnapshotPrefix(snapshotName);
    createSnapshotAndWait(sourceBucket, snapshotName);

    // Send 10 commands with 10 keys to replicate each.
    // The start key of each split is the full snapshot key name of the first key in the split (inclusive),
    // except for the first split which starts from the beginning of the snapshot.
    final int numOfCommands = 10;
    final int batchSplitSize = 10;
    List<String> snapshotKeyNames = listSnapshotKeyNames(sourceBucket, snapshotKeyPrefix);
    assertEquals(expectedReplicatedKeys.size(), snapshotKeyNames.size());
    for (int i = 0; i < numOfCommands; i++) {
      String startKey = i == 0 ? "" : snapshotKeyNames.get(i * batchSplitSize);
      InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand =
          new InitialBatchReplicationTaskCommand.Builder()
              .setSourceSnapshot(snapshotName)
              .setSnapshotKeyPrefix(snapshotKeyPrefix)
              .setStartKey(startKey)
              .setNumOfEntries(batchSplitSize)
              .build();

      sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
          BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationTaskCommand, null);
    }

    // Wait until the jobworkers have replicated all the keys to the target bucket
    final int finalReplicationExpectedKeys = expectedReplicatedKeys.size();
    await(90_000, 1000, () -> countKeys(targetBucket) == finalReplicationExpectedKeys &&
        spyListener.getSuccessfulCommandCount() == numOfCommands);

    validateReplicatedKeys(targetBucket, expectedReplicatedKeys, expectedReplicatedKeys.size());

    validateCommandsAndLastExecution(spyListener, bucketReplicationInfo,
        BucketReplicationStageProto.BATCH_REPLICATION, numOfCommands, 0,
        batchSplitSize, 0);
  }

  @Test
  void testIncrementalReplication() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    // Create the base snapshot as the initial batch replication
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    String fromSnapshot = baseSnapshotName;

    createSnapshotAndWait(sourceBucket, fromSnapshot);

    // Test CREATE DiffType
    final int keyCount = 100;
    final Map<String, OzoneKey> expectedCreatedKeys = new HashMap<>();
    for (int i = 1; i <= keyCount; i++) {
      OzoneKey key = createFileKey(sourceBucket, "key-" + i);
      expectedCreatedKeys.put(key.getName(), key);
    }

    String currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, fromSnapshot, currentSnapshot);

    final int incrementalSplitSize = 10;
    final int expectedNumOfCreateDiffCommands = 10;

    splitAndSendIncrementalCommands(sourceBucket, bucketReplicationInfo, fromSnapshot,
        currentSnapshot, sourceClusterOMLeader, incrementalSplitSize, expectedNumOfCreateDiffCommands);
    // Wait until the jobworkers have replicated all the keys to the target bucket
    await(90_000, 1000, () -> countKeys(targetBucket) == keyCount &&
        spyListener.getSuccessfulCommandCount() == expectedNumOfCreateDiffCommands);

    validateReplicatedKeys(targetBucket, expectedCreatedKeys, keyCount);

    validateCommandsAndLastExecution(spyListener, bucketReplicationInfo,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION, expectedNumOfCreateDiffCommands,
        0, incrementalSplitSize, 0);

    spyListener.reset();

    // Test MODIFY DiffType
    currentSnapshot = replicateAndValidateModifications(sourceBucket, targetBucket, bucketReplicationInfo,
        spyListener, sourceClusterOMLeader, baseSnapshotName, currentSnapshot, keyCount, incrementalSplitSize);

    spyListener.reset();

    // Test RENAME DiffType
    final Map<String, String> expectedRenamedKeys = new HashMap<>(); // previous -> renamed key
    final List<String> expectedExcludedRenamedKeys = new ArrayList<>();
    for (int i = 1; i <= keyCount; i++) {
      final String keyName = "key-" + i;
      final String renamedKeyName = keyName + "-rename";
      if (i <= 50) { // key-1 - key-50
        // Rename the key
        sourceBucket.renameKey(keyName, renamedKeyName);
        expectedRenamedKeys.put(keyName, renamedKeyName);
      } else { // key-51 - key-100
        // Rename the key and then rename back to the original key name
        sourceBucket.renameKey(keyName, renamedKeyName);
        sourceBucket.renameKey(renamedKeyName, keyName);
        expectedExcludedRenamedKeys.add(keyName);
      }
    }

    // Replicate the rename operations in the source bucket
    fromSnapshot = currentSnapshot;
    currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, fromSnapshot, currentSnapshot);

    final int expectedNumOfRenameDiffCommands = 10;
    splitAndSendIncrementalCommands(sourceBucket, bucketReplicationInfo, fromSnapshot,
        currentSnapshot, sourceClusterOMLeader, incrementalSplitSize, expectedNumOfRenameDiffCommands);

    awaitSuccessfulCommands(spyListener, expectedNumOfRenameDiffCommands);

    for (Map.Entry<String, String> expectedRenamedKey : expectedRenamedKeys.entrySet()) {
      // Previous key should not exist
      OMException ex = assertThrows(OMException.class,
          () -> targetBucket.headObject(expectedRenamedKey.getKey()));
      assertThat(ex.getResult()).isEqualTo(ResultCodes.KEY_NOT_FOUND);

      // Renamed key should exist
      assertNotNull(targetBucket.headObject(expectedRenamedKey.getValue()));
      // rename back for later
      sourceBucket.renameKey(expectedRenamedKey.getValue(), expectedRenamedKey.getKey());
    }

    for (String expectedExcludedRenamedKey : expectedExcludedRenamedKeys) {
      assertNotNull(targetBucket.headObject(expectedExcludedRenamedKey));
      OMException ex = assertThrows(OMException.class,
          () -> targetBucket.headObject(expectedExcludedRenamedKey + "-rename"));
      assertThat(ex.getResult()).isEqualTo(ResultCodes.KEY_NOT_FOUND);
    }

    spyListener.reset();
    // Test DELETE DiffType
    List<String> keysToDelete = new ArrayList<>();
    for (int i = 1; i <= keyCount; i++) {
      final String keyName = "key-" + i;
      if (i <= 50) {
        sourceBucket.deleteKey(keyName);
      } else {
        keysToDelete.add(keyName);
      }
    }
    sourceBucket.deleteKeys(keysToDelete);

    fromSnapshot = currentSnapshot;
    currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, fromSnapshot, currentSnapshot);

    // Some of the previous renamed keys that were renamed back will still able to be deleted as a
    // single snapdiff entry
    // e.g. key-1 -> rename to key-1-rename -> rename to key-1 -> delete key-1
    // this will end up with "- ./key-1-rename" diff entry
    final int expectedNumOfDeleteDiffCommands = 10;
    splitAndSendIncrementalCommands(sourceBucket, bucketReplicationInfo, fromSnapshot,
        currentSnapshot, sourceClusterOMLeader, incrementalSplitSize, expectedNumOfDeleteDiffCommands);

    awaitSuccessfulCommands(spyListener, expectedNumOfDeleteDiffCommands);

    for (int i = 1; i <= keyCount; i++) {
      final String keyName = "key-" + i;
      final String renamedKeyName = keyName + "-rename";
      OMException ex = assertThrows(OMException.class,
          () -> targetBucket.headObject(keyName));
      assertThat(ex.getResult()).isEqualTo(ResultCodes.KEY_NOT_FOUND);
      ex = assertThrows(OMException.class,
          () -> targetBucket.headObject(renamedKeyName));
      assertThat(ex.getResult()).isEqualTo(ResultCodes.KEY_NOT_FOUND);
    }
  }

  /**
   * Modify the source keys, replicate the MODIFY snapdiff entries and validate the target keys.
   * @return the current snapshot name.
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  private String replicateAndValidateModifications(OzoneBucket sourceBucket, OzoneBucket targetBucket,
      OmBucketReplicationInfo bucketReplicationInfo, TestBucketReplicationTaskCommandListener spyListener,
      OzoneManager sourceClusterOMLeader, String baseSnapshotName, String previousSnapshot, int keyCount,
      int incrementalSplitSize) throws Exception {
    // Will first handle modifications that are expected to be sent
    // to the target bucket, afterwards the ones that are not expected
    // to be propagated.
    final Map<String, OzoneKey> expectedModifiedKeys = new HashMap<>();
    final List<String> expectedExcludedKeys = new ArrayList<>();
    for (int i = 1; i <= keyCount; i++) {
      final String keyName = "key-" + i;
      if (i <= 10) { // key-1 - key-10
        // Overwrite the key
        OzoneKey key = createFileKey(sourceBucket, keyName);
        expectedModifiedKeys.put(key.getName(), key);
      } else if (i <= 20) { // key-11 - key-20
        // Overwrite with the same data and metadata
        OzoneKeyDetails previousKey = sourceBucket.getKey(keyName);
        byte[] previousKeyData = readKeyContent(previousKey);
        OzoneKey key = createFileKey(sourceBucket, keyName,
            DEFAULT_REPLICATION_CONFIG, previousKeyData, previousKey.getMetadata(),
            previousKey.getTags());
        expectedModifiedKeys.put(key.getName(), key);
      } else if (i <= 30) { // key-21 - key-30
        // Overwrite with different ReplicationConfig
        OzoneKeyDetails previousKey = sourceBucket.getKey(keyName);
        byte[] previousKeyData = readKeyContent(previousKey);
        OzoneKey key = createFileKey(sourceBucket, keyName,
            RatisReplicationConfig.getInstance(ONE),
            previousKeyData, previousKey.getMetadata(),
            previousKey.getTags());
        expectedModifiedKeys.put(key.getName(), key);
      } else if (i <= 40) { // key-31 - key-40
        // Overwrite the object tags
        Map<String, String> updatedObjectTags = ImmutableMap.of(
            "updatedTagKey1", "updatedTagValue1");
        sourceBucket.putObjectTagging(keyName, updatedObjectTags);
        OzoneKey key = sourceBucket.getKey(keyName);
        expectedModifiedKeys.put(keyName, key);
      } else if (i <= 50) { // key-41 - key-50
        // Change the ACLs, the ACL change itself is not replicated
        OzoneAcl aclToAdd = OzoneAcl.of(USER, "replicationuser", ACCESS, ACLType.READ);
        sourceClusterClient.getObjectStore().addAcl(
            new OzoneObjInfo.Builder()
                .setVolumeName(sourceBucket.getVolumeName())
                .setBucketName(sourceBucket.getName())
                .setKeyName(keyName)
                .setResType(ResourceType.KEY)
                .setStoreType(StoreType.OZONE)
                .build(),
            aclToAdd
        );
        expectedExcludedKeys.add(keyName);
      }
    }

    // Replicate the modification operations in the source bucket
    String fromSnapshot = previousSnapshot;
    String currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, fromSnapshot, currentSnapshot);

    // The snapdiff includes the ACL modifications, which are also sent as commands
    final int expectedNumOfModifyDiffCommands =
        (expectedModifiedKeys.size() + expectedExcludedKeys.size()) / incrementalSplitSize;
    splitAndSendIncrementalCommands(sourceBucket, bucketReplicationInfo, fromSnapshot,
        currentSnapshot, sourceClusterOMLeader, incrementalSplitSize, expectedNumOfModifyDiffCommands);

    awaitSuccessfulCommands(spyListener, expectedNumOfModifyDiffCommands);

    Map<String, OzoneKey> targetBucketKeys = new HashMap<>();
    Iterator<? extends OzoneKey> iterator = targetBucket.listKeys(null);
    while (iterator.hasNext()) {
      OzoneKey next = iterator.next();
      targetBucketKeys.put(next.getName(), next);
    }
    // There are no additional keys created / deleted, size should still be
    // the same
    assertEquals(keyCount, targetBucketKeys.size());
    refreshAllKeys(targetBucket, targetBucketKeys);

    // For the modified keys, need to check that the source and target keys
    // are the same (i.e. the modification has been propagated to the target bucket)
    for (Map.Entry<String, OzoneKey> expectedModifiedKeyEntry : expectedModifiedKeys.entrySet()) {
      OzoneKey sourceKey = expectedModifiedKeyEntry.getValue();
      OzoneKey targetKey = targetBucketKeys.get(expectedModifiedKeyEntry.getKey());
      // TODO(BR): Currently, due to possible difference in the UGI for the OM and the Jobworker, the modified key ACL
      //  might be different due to the default USER ACL when uploading a key. In the future, when MODIFY diff entry
      //  does not require reuploading the key, we can re-enable the ACL assertion.
      assertTrue(BucketReplicationTaskCommandHandler.isKeyDetailsSame(sourceKey, targetKey, false),
          () -> "source key " + sourceKey.getName() + " and target key " + targetKey.getName()
              + " should be equal");
      assertArrayEquals(readKeyContent(sourceBucket.getKey(sourceKey.getName())),
          readKeyContent((OzoneKeyDetails) targetKey));
    }

    // For the ACL modified keys, we expect the source and target key ACLs to be different
    for (String excludedKey : expectedExcludedKeys) {
      OzoneKey targetKey = targetBucketKeys.get(excludedKey);
      OzoneKey sourceKey = sourceBucket.getKey(excludedKey);
      boolean isAclEquals = Objects.equals(getKeyAcls(sourceClusterClient, sourceBucket, excludedKey),
          getKeyAcls(targetClusterClient, targetBucket, excludedKey));
      boolean isKeyDetailsSame = BucketReplicationTaskCommandHandler.isKeyDetailsSame(sourceKey, targetKey, false);
      assertFalse(isKeyDetailsSame && isAclEquals,
          () -> "source key " + sourceKey.getName() + " and target key " + targetKey.getName()
              + " should not be equal");
    }
    return currentSnapshot;
  }

  @Test
  void testPartialBatchReplicationRetry() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    // These will be sent as part of batch replication retry
    final Map<String, OzoneKey> expectedPartialReplicatedKeys = new HashMap<>();
    // These will not be sent
    final Map<String, OzoneKey> expectedNotPartialReplicatedKeys = new HashMap<>();
    for (int i = 1; i <= 10; i++) {
      OzoneKey key = createFileKey(sourceBucket, "key-" + i);
      if (i % 2 == 0) {
        expectedPartialReplicatedKeys.put(key.getName(), key);
      } else {
        expectedNotPartialReplicatedKeys.put(key.getName(), key);
      }
    }

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    final String snapshotKeyPrefix = OmSnapshotManager.getSnapshotPrefix(snapshotName);
    createSnapshotAndWait(sourceBucket, snapshotName);

    List<String> retryKeys = expectedPartialReplicatedKeys.keySet().stream()
        .map(key -> snapshotKeyPrefix + key)
        .collect(Collectors.toList());

    InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand =
        new InitialBatchReplicationTaskCommand.Builder()
            .setSourceSnapshot(snapshotName)
            .setSnapshotKeyPrefix(snapshotKeyPrefix)
            .setStartKey("")
            .setNumOfEntries(10)
            .setRetryKeys(retryKeys)
            .build();

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationTaskCommand, null);

    // Wait until the jobworkers have have replicated the keys to the target bucket
    await(30_000, 500, () -> spyListener.getSuccessfulCommandCount() == 1);

    validateReplicatedKeys(targetBucket, expectedPartialReplicatedKeys, expectedPartialReplicatedKeys.size());

    for (String excludedKey : expectedNotPartialReplicatedKeys.keySet()) {
      OMException omException = assertThrows(OMException.class, () -> targetBucket.headObject(excludedKey));
      assertEquals(ResultCodes.KEY_NOT_FOUND, omException.getResult());
    }

    validateCommandsAndLastExecution(spyListener, bucketReplicationInfo,
        BucketReplicationStageProto.BATCH_REPLICATION, 1, 0,
        expectedPartialReplicatedKeys.size(), 0);
  }

  @Test
  void testPartialIncrementalReplicationRetry() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    // Create the base snapshot as the initial batch replication
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    String fromSnapshot = baseSnapshotName;

    createSnapshotAndWait(sourceBucket, fromSnapshot);

    final int diffCount = 10;
    final Map<DiffReportEntryProto, OzoneKey> expectedPartialReplicatedDiffs = new HashMap<>();
    final Map<String, OzoneKey> expectedCreatedKeys = new HashMap<>();
    final Map<DiffReportEntryProto, OzoneKey> expectedPartialReplicatedExcludedDiffs = new HashMap<>();
    for (int i = 1; i <= diffCount; i++) {
      OzoneKey key = createFileKey(sourceBucket, "key-" + i);
      DiffReportEntryProto diffReportEntryProto = DiffReportEntryProto.newBuilder()
          .setDiffType(DiffTypeProto.CREATE)
          .setSourcePath("key-" + i)
          .build();
      if (i % 2 == 0) {
        expectedPartialReplicatedDiffs.put(diffReportEntryProto, key);
        expectedCreatedKeys.put(key.getName(), key);
      } else {
        expectedPartialReplicatedExcludedDiffs.put(diffReportEntryProto, key);
      }
    }

    String currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, fromSnapshot, currentSnapshot);

    IncrementalReplicationTaskCommand incrementalReplicationTaskCommand =
        newIncrementalReplicationTaskCommand(fromSnapshot, currentSnapshot, "", diffCount)
            .setRetryDiffs(new ArrayList<>(expectedPartialReplicatedDiffs.keySet()))
            .build();
    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null, incrementalReplicationTaskCommand);

    // Wait until the jobworkers have have replicated the keys to the target bucket
    await(30_000, 500, () -> spyListener.getSuccessfulCommandCount() == 1);

    validateReplicatedKeys(targetBucket, expectedCreatedKeys, expectedCreatedKeys.size());

    for (OzoneKey excludedKey : expectedPartialReplicatedExcludedDiffs.values()) {
      OMException omException = assertThrows(OMException.class,
          () -> targetBucket.headObject(excludedKey.getName()));
      assertEquals(ResultCodes.KEY_NOT_FOUND, omException.getResult());
    }

    validateCommandsAndLastExecution(spyListener, bucketReplicationInfo,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION, 1, 0,
        expectedPartialReplicatedDiffs.size(), 0);
  }

  @Test
  void testInitialBatchReplicationWithSnapshotNotFound() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, newInitialBatchReplicationTaskCommand(snapshotName), null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.SNAPSHOT_NOT_FOUND);
  }

  @Test
  void testInitialBatchReplicationWithSnapshotNotActive() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());

    createSnapshotAndWait(sourceBucket, snapshotName);
    deleteSnapshotAndWait(sourceBucket, snapshotName);

    OmBucketReplicationInfo bucketReplicationInfo =
        newBucketReplicationInfo(sourceBucket, targetBucket, BucketReplicationStage.BATCH_REPLICATION);

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, newInitialBatchReplicationTaskCommand(snapshotName), null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertEquals(1, spyListener.getFailedCommandCount());
    assertEquals(0, spyListener.getSuccessfulCommandCount());
    assertFalse(spyListener.getLastExecutionResults().hasBucketReplicationTaskResults());

    assertTrue(spyListener.getLastStatusInfo().getResultCode() == CommandResultCode.SNAPSHOT_NOT_ACTIVE ||
        spyListener.getLastStatusInfo().getResultCode() == CommandResultCode.SNAPSHOT_NOT_FOUND);
  }

  @Test
  void testInitialBatchReplicationWithDeletedTargetBucket() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    for (int i = 1; i <= 10; i++) {
      createFileKey(sourceBucket, "key-" + i);
    }

    // Delete target bucket
    targetClusterClient.getObjectStore().getVolume(targetBucket.getVolumeName()).deleteBucket(targetBucket.getName());

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    createSnapshotAndWait(sourceBucket, snapshotName);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, newInitialBatchReplicationTaskCommand(snapshotName), null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    assertCommandFailedWithoutResults(spyListener, CommandResultCode.BUCKET_NOT_FOUND);
  }

  @Test
  void testInitialBatchReplicationWithUnsupportedTargetServiceId() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, "invalid-target-service-id");

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, newInitialBatchReplicationTaskCommand(snapshotName), null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    assertCommandFailedWithoutResults(spyListener, CommandResultCode.UNSUPPORTED_OM_SERVICE);
  }

  @Test
  void testInitialBatchReplicationWithPermissionDenied() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneVolume sourceVolume = sourceClusterClient.getObjectStore().getVolume(sourceBucket.getVolumeName());
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    OzoneVolume targetVolume = targetClusterClient.getObjectStore().getVolume(targetBucket.getVolumeName());
    List<OzoneAcl> denyAcls = getJobworkerDenyAcls();

    // We remove the ACL from the target volume and bucket
    targetVolume.setAcl(denyAcls);
    targetBucket.setAcl(denyAcls);

    for (int i = 1; i <= 10; i++) {
      createFileKey(sourceBucket, "key-" + i);
    }

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());

    createSnapshotAndWait(sourceBucket, snapshotName);

    InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand =
        newInitialBatchReplicationTaskCommand(snapshotName);

    OmBucketReplicationInfo bucketReplicationInfo =
        newBucketReplicationInfo(sourceBucket, targetBucket, BucketReplicationStage.BATCH_REPLICATION);

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationTaskCommand, null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.PERMISSION_DENIED);

    spyListener.reset();

    // Now we remove the volume and bucket ACLs from the source bucket and send another command
    sourceVolume.setAcl(denyAcls);
    sourceBucket.setAcl(denyAcls);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, initialBatchReplicationTaskCommand, null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.PERMISSION_DENIED);
  }

  @Test
  void testInitialBatchReplicationWithTargetBucketNamespaceQuotaExceeded() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    for (int i = 1; i <= 10; i++) {
      createFileKey(sourceBucket, "key-" + i);
    }

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    createSnapshotAndWait(sourceBucket, snapshotName);

    // Limit the namespace quota to be 5 (so only 5 keys can be replicated)
    targetBucket.setQuota(OzoneQuota.parseNameSpaceQuota("5"));

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, newInitialBatchReplicationTaskCommand(snapshotName), null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    InitialBatchReplicationResultsProto initialBatchReplicationResultsProto =
        assertPartialReplications(spyListener).getInitialBatchReplicationResults();
    assertEquals(5, initialBatchReplicationResultsProto.getFailedKeysCount());
    assertEquals(5, initialBatchReplicationResultsProto.getReplicatedKeyCount());
    for (BatchReplicationKeyResult failedKey : initialBatchReplicationResultsProto.getFailedKeysList()) {
      assertEquals(CommandResultCode.QUOTA_EXCEEDED, failedKey.getResultCode());
    }
  }

  @Test
  void testInitialBatchReplicationWithTargetBucketSpaceQuotaExceeded() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    for (int i = 1; i <= 10; i++) {
      createFileKey(sourceBucket, "key-" + i);
    }
    OzoneKey sampleKey = sourceBucket.getKey("key-1");

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String snapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    createSnapshotAndWait(sourceBucket, snapshotName);

    // Limit the space quota to only have enough quota for 3 keys
    setSpaceQuotaForKeys(targetBucket, sampleKey, 3);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.BATCH_REPLICATION, newInitialBatchReplicationTaskCommand(snapshotName), null);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    InitialBatchReplicationResultsProto initialBatchReplicationResultsProto =
        assertPartialReplications(spyListener).getInitialBatchReplicationResults();
    assertEquals(7, initialBatchReplicationResultsProto.getFailedKeysCount());
    assertEquals(3, initialBatchReplicationResultsProto.getReplicatedKeyCount());
    for (BatchReplicationKeyResult failedKey : initialBatchReplicationResultsProto.getFailedKeysList()) {
      assertEquals(CommandResultCode.QUOTA_EXCEEDED, failedKey.getResultCode());
    }
  }

  @Test
  void testIncrementalReplicationWithSnapshotNotFound() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    // Create the base snapshot as the initial batch replication
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    String fromSnapshot = baseSnapshotName;
    String toSnapshot = baseSnapshotName + "-" + Time.now();

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(fromSnapshot, toSnapshot, "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.SNAPSHOT_NOT_FOUND);
  }

  @Test
  void testIncrementalReplicationWithSnapshotNotActive() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, 10);
    String fromSnapshot = snapshots[0];
    String currentSnapshot = snapshots[1];

    // Delete the snapshot, the snapdiff should fail
    deleteSnapshotAndWait(sourceBucket, fromSnapshot);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(fromSnapshot, currentSnapshot, "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.SNAPSHOT_NOT_ACTIVE);
  }

  @Test
  void testIncrementalReplicationWithSnapdiffNotDone() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    // Create the base snapshot as the initial batch replication
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    String fromSnapshotName = baseSnapshotName;

    createSnapshotAndWait(sourceBucket, fromSnapshotName);
    OzoneSnapshot fromSnapshot = sourceClusterClient.getObjectStore().getSnapshotInfo(
        sourceBucket.getVolumeName(), sourceBucket.getName(), fromSnapshotName);

    String currentSnapshotName = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshotName);
    OzoneSnapshot currentSnapshot = sourceClusterClient.getObjectStore().getSnapshotInfo(
        sourceBucket.getVolumeName(), sourceBucket.getName(), currentSnapshotName);

    // We create a "Snapdiff" entry with CANCELLED JobStatus directly instead of actually
    // triggering snapdiff since snapdiff can complete quickly and causing the test to be flaky.
    // The snapdiff jobs are local to each OM and the jobworker reads the snapdiff from the OM leader.
    PersistentMap<String, SnapshotDiffJob> snapshotDiffJobTable =
        sourceClusterOMLeader.getOmSnapshotManager().getSnapshotDiffManager().getSnapDiffJobTable();

    // See SnapshotDiffManager generateSnapDiffJobKey
    String jobKey = fromSnapshot.getSnapshotId() + "-" + currentSnapshot.getSnapshotId();
    String jobId = UUID.randomUUID().toString();
    SnapshotDiffJob snapdiffJob = new SnapshotDiffJob(System.currentTimeMillis(), jobId,
        CANCELLED, sourceBucket.getVolumeName(), sourceBucket.getName(), fromSnapshotName, currentSnapshotName,
        false, false, 0L, null, 0.0, null);
    snapshotDiffJobTable.put(jobKey, snapdiffJob);

    SnapshotDiffResponse snapshotDiffResponse = sourceClusterClient.getObjectStore().snapshotDiff(
        sourceBucket.getVolumeName(), sourceBucket.getName(), fromSnapshot.getName(), currentSnapshot.getName(),
        "", 1);
    assertEquals(CANCELLED, snapshotDiffResponse.getJobStatus());

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(fromSnapshotName, currentSnapshotName, "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertEquals(1, spyListener.getFailedCommandCount());
    assertEquals(0, spyListener.getSuccessfulCommandCount());
    assertTrue(spyListener.getLastExecutionResults().hasBucketReplicationTaskResults());
    assertTrue(spyListener.getLastExecutionResults().getBucketReplicationTaskResults()
        .hasIncrementalReplicationResults());
    assertEquals(0, spyListener.getLastExecutionResults().getBucketReplicationTaskResults()
        .getIncrementalReplicationResults().getReplicatedDiffCount());
    assertEquals(CommandResultCode.SNAPDIFF_NOT_DONE, spyListener.getLastStatusInfo().getResultCode());
  }

  @Test
  void testIncrementalReplicationWithDeletedTargetBucket() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    // Delete target bucket
    targetClusterClient.getObjectStore().getVolume(targetBucket.getVolumeName()).deleteBucket(targetBucket.getName());

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, 10);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(snapshots[0], snapshots[1], "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.BUCKET_NOT_FOUND);
  }

  @Test
  void testIncrementalReplicationWithUnsupportedTargetServiceId() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, "invalid-target-service-id");

    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, 10);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(snapshots[0], snapshots[1], "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.UNSUPPORTED_OM_SERVICE);
  }

  @Test
  void testIncrementalReplicationWithPermissionDenied() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneVolume sourceVolume = sourceClusterClient.getObjectStore().getVolume(sourceBucket.getVolumeName());
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();
    OzoneVolume targetVolume = targetClusterClient.getObjectStore().getVolume(targetBucket.getVolumeName());
    List<OzoneAcl> denyAcls = getJobworkerDenyAcls();

    // We remove the ACL from the target volume and bucket
    targetVolume.setAcl(denyAcls);
    targetBucket.setAcl(denyAcls);

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, 10);

    IncrementalReplicationTaskCommand incrementalReplicationTaskCommand =
        newIncrementalReplicationTaskCommand(snapshots[0], snapshots[1], "", 10).build();

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null, incrementalReplicationTaskCommand);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.PERMISSION_DENIED);

    spyListener.reset();

    // Now we remove the volume and bucket ACLs from the source bucket and send another command
    sourceVolume.setAcl(denyAcls);
    sourceBucket.setAcl(denyAcls);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null, incrementalReplicationTaskCommand);

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    assertCommandFailedWithoutResults(spyListener, CommandResultCode.PERMISSION_DENIED);
  }

  @Test
  void testIncrementalReplicationWithTargetBucketNamespaceQuotaExceeded() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, 10);

    // Limit the namespace quota to be 5 (so only 5 keys can be replicated)
    targetBucket.setQuota(OzoneQuota.parseNameSpaceQuota("5"));

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(snapshots[0], snapshots[1], "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    IncrementalReplicationResultsProto incrementalReplicationResultsProto =
        assertPartialReplications(spyListener).getIncrementalReplicationResults();
    assertEquals(5, incrementalReplicationResultsProto.getFailedDiffsCount());
    assertEquals(5, incrementalReplicationResultsProto.getReplicatedDiffCount());
    for (IncrementalReplicationKeyResult failedKey : incrementalReplicationResultsProto.getFailedDiffsList()) {
      assertEquals(CommandResultCode.QUOTA_EXCEEDED, failedKey.getResultCode());
    }
  }

  @Test
  void testIncrementalReplicationWithTargetBucketSpaceQuotaExceeded() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, 10);
    OzoneKey sampleKey = sourceBucket.getKey("key-1");

    // Limit the space quota to only have enough quota for 3 keys
    setSpaceQuotaForKeys(targetBucket, sampleKey, 3);

    sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
        BucketReplicationStage.INCREMENTAL_REPLICATION, null,
        newIncrementalReplicationTaskCommand(snapshots[0], snapshots[1], "", 10).build());

    await(30_000, 1000, () -> spyListener.getFailedCommandCount() > 0);

    // Verify command failure
    IncrementalReplicationResultsProto incrementalReplicationResultsProto =
        assertPartialReplications(spyListener).getIncrementalReplicationResults();
    assertEquals(7, incrementalReplicationResultsProto.getFailedDiffsCount());
    assertEquals(3, incrementalReplicationResultsProto.getReplicatedDiffCount());
    for (IncrementalReplicationKeyResult failedKey : incrementalReplicationResultsProto.getFailedDiffsList()) {
      assertEquals(CommandResultCode.QUOTA_EXCEEDED, failedKey.getResultCode());
    }
  }

  @Test
  void testIncrementalReplicationDeleteWithTargetKeyNotExists() throws Exception {
    Pair<OzoneBucket, OzoneBucket> sourceAndTargetBuckets = setupSourceAndTargetBuckets();
    OzoneBucket sourceBucket = sourceAndTargetBuckets.getLeft();
    OzoneBucket targetBucket = sourceAndTargetBuckets.getRight();

    final OzoneManager sourceClusterOMLeader = sourceCluster.getOMLeader();

    TestBucketReplicationTaskCommandListener spyListener = setupSpyListener(sourceClusterOMLeader);

    OmBucketReplicationInfo bucketReplicationInfo =
        createBucketReplication(sourceBucket, targetBucket, TARGET_OM_SERVICE_ID);

    // Create the base snapshot as the initial batch replication
    final int keyCount = 100;
    String[] snapshots = createSnapshotsWithKeysAndWaitForSnapdiff(sourceBucket, targetBucket, keyCount);
    String baseSnapshotName = snapshots[0];
    String fromSnapshot = snapshots[0];
    String currentSnapshot = snapshots[1];

    // Test CREATE DiffType
    final int incrementalSplitSize = 10;
    final int expectedNumOfCreateDiffCommands = 10;

    splitAndSendIncrementalCommands(sourceBucket, bucketReplicationInfo, fromSnapshot,
        currentSnapshot, sourceClusterOMLeader, incrementalSplitSize, expectedNumOfCreateDiffCommands);
    // Wait until the jobworkers have replicated all the keys to the target bucket
    await(90_000, 1000, () -> countKeys(targetBucket) == keyCount &&
        spyListener.getSuccessfulCommandCount() == expectedNumOfCreateDiffCommands);

    validateCommandsAndLastExecution(spyListener, bucketReplicationInfo,
        BucketReplicationStageProto.INCREMENTAL_REPLICATION, expectedNumOfCreateDiffCommands,
        0, incrementalSplitSize, 0);

    spyListener.reset();
    // Test DELETE DiffType
    List<String> keysToDelete = new ArrayList<>();
    for (int i = 1; i <= keyCount; i++) {
      final String keyName = "key-" + i;
      if (i <= 50) {
        sourceBucket.deleteKey(keyName);
        // Important: Also delete the target bucket
        targetBucket.deleteKey(keyName);
      } else {
        keysToDelete.add(keyName);
      }
    }
    sourceBucket.deleteKeys(keysToDelete);
    targetBucket.deleteKeys(keysToDelete);

    fromSnapshot = currentSnapshot;
    currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, fromSnapshot, currentSnapshot);

    final int expectedNumOfDeleteDiffCommands = 10;

    // Although the DELETE snapdiff should throw KEY_NOT_FOUND, the command should be considered successful
    // since the outcome (i.e. that the keys are deleted) are achieved.
    splitAndSendIncrementalCommands(sourceBucket, bucketReplicationInfo, fromSnapshot,
        currentSnapshot, sourceClusterOMLeader, incrementalSplitSize, expectedNumOfDeleteDiffCommands);

    awaitSuccessfulCommands(spyListener, expectedNumOfDeleteDiffCommands);

    for (int i = 1; i <= keyCount; i++) {
      final String keyName = "key-" + i;
      OMException ex = assertThrows(OMException.class,
          () -> targetBucket.headObject(keyName));
      assertThat(ex.getResult()).isEqualTo(ResultCodes.KEY_NOT_FOUND);
    }
  }

  private TestBucketReplicationTaskCommandListener setupSpyListener(OzoneManager omLeader) {
    OMJobworkerCommandManager commandManager =
        omLeader.getOMJobworkerCommandManager();
    JobworkerCommandListener originalListener = commandManager.getListener(
        OMJobworkerCommandProto.Type.bucketReplicationTaskCommand
    );

    if (originalListener instanceof TestBucketReplicationTaskCommandListener) {
      // Do not stack the spy listeners of the previous tests
      originalListener = ((TestBucketReplicationTaskCommandListener) originalListener).getDelegate();
    }
    TestBucketReplicationTaskCommandListener spyListener =
        new TestBucketReplicationTaskCommandListener(originalListener);
    spyListener.reset();

    commandManager.setListener(Type.bucketReplicationTaskCommand, spyListener);

    return spyListener;
  }

  /**
   * Listener that counts the command status updates and delegates to the original listener.
   */
  private static class TestBucketReplicationTaskCommandListener implements
      JobworkerCommandListener {
    private final JobworkerCommandListener delegate;
    private volatile int successfulCommandCount = 0;
    private volatile int failedCommandCount = 0;
    private volatile int sentCommandCount = 0;
    private volatile CommandExecutionResultsProto lastExecutionResults;
    private volatile JobworkerCommandInfo lastStatusInfo;

    TestBucketReplicationTaskCommandListener(JobworkerCommandListener delegate) {
      this.delegate = delegate;
    }

    public JobworkerCommandListener getDelegate() {
      return delegate;
    }

    public void reset() {
      successfulCommandCount = 0;
      failedCommandCount = 0;
      sentCommandCount = 0;
      lastExecutionResults = null;
      lastStatusInfo = null;
    }

    @Override
    public void onSendCommand(OMJobworkerCommandProto command, UUID jobworkerUuid) {
      sentCommandCount++;
      if (delegate != null) {
        delegate.onSendCommand(command, jobworkerUuid);
      }
    }

    @Override
    public void onCommandSucceeded(JobworkerCommandInfo statusInfo,
        CommandExecutionResultsProto executionResultsProto, JobworkerDetails jobworkerDetails) {
      this.lastStatusInfo = statusInfo;
      this.lastExecutionResults = executionResultsProto;
      successfulCommandCount++;
      LOG.info("lastExecutionResults {}", executionResultsProto.getBucketReplicationTaskResults());
      if (delegate != null) {
        delegate.onCommandSucceeded(statusInfo, executionResultsProto, jobworkerDetails);
      }
    }

    @Override
    public void onCommandFailed(JobworkerCommandInfo statusInfo,
        CommandExecutionResultsProto executionResultsProto, JobworkerDetails jobworkerDetails) {
      this.lastStatusInfo = statusInfo;
      this.lastExecutionResults = executionResultsProto;
      failedCommandCount++;
      if (delegate != null) {
        delegate.onCommandFailed(statusInfo, executionResultsProto, jobworkerDetails);
      }
    }

    @Override
    public void onCommandExecuting(JobworkerCommandInfo statusInfo, JobworkerDetails jobworkerDetails) {
      if (delegate != null) {
        delegate.onCommandExecuting(statusInfo, jobworkerDetails);
      }
    }

    @Override
    public void onStatusUpdateTimeout(JobworkerCommandInfo statusInfo, UUID jobworkerUuid) {
      if (delegate != null) {
        delegate.onStatusUpdateTimeout(statusInfo, jobworkerUuid);
      }
    }

    public int getSuccessfulCommandCount() {
      return successfulCommandCount;
    }

    public int getFailedCommandCount() {
      return failedCommandCount;
    }

    public int getSentCommandCount() {
      return sentCommandCount;
    }

    public CommandExecutionResultsProto getLastExecutionResults() {
      return lastExecutionResults;
    }

    public JobworkerCommandInfo getLastStatusInfo() {
      return lastStatusInfo;
    }
  }

  private Pair<OzoneBucket, OzoneBucket> setupSourceAndTargetBuckets() throws Exception {
    // By default we give ALL access for jobworkers for non-permission related tests.
    // The DEFAULT ACL is inherited by the keys, so that the jobworker can also read the source keys.
    final List<OzoneAcl> jobworkerDefaultAcls = Arrays.asList(
        OzoneAcl.of(USER, jobworkerUgi.getUserName(), ACCESS, ACLType.ALL),
        OzoneAcl.of(USER, jobworkerUgi.getUserName(), DEFAULT, ACLType.ALL));

    BucketArgs bucketArgs = BucketArgs.newBuilder()
        .setBucketLayout(DEFAULT_BUCKET_LAYOUT)
        .build();
    final String sourceClusterVolumeName = StringUtils.truncate("source-vol-" + getTestName().toLowerCase(), 63);
    final String sourceClusterBucketName = StringUtils.truncate("source-buck-" + getTestName().toLowerCase(), 63);
    sourceClusterClient.getObjectStore().createVolume(sourceClusterVolumeName);
    OzoneVolume sourceClusterVolume = sourceClusterClient.getObjectStore().getVolume(sourceClusterVolumeName);
    sourceClusterVolume.setAcl(jobworkerDefaultAcls);
    sourceClusterVolume.createBucket(sourceClusterBucketName, bucketArgs);
    OzoneBucket sourceBucket = sourceClusterVolume.getBucket(sourceClusterBucketName);
    sourceBucket.setAcl(jobworkerDefaultAcls);

    final String targetClusterVolumeName = StringUtils.truncate("target-vol-" + getTestName().toLowerCase(), 63);
    final String targetClusterBucketName = StringUtils.truncate("target-buck-" + getTestName().toLowerCase(), 63);
    targetClusterClient.getObjectStore().createVolume(targetClusterVolumeName);
    OzoneVolume targetClusterVolume = targetClusterClient.getObjectStore().getVolume(targetClusterVolumeName);
    targetClusterVolume.setAcl(jobworkerDefaultAcls);
    targetClusterVolume.createBucket(targetClusterBucketName, bucketArgs);
    OzoneBucket targetBucket = targetClusterVolume.getBucket(targetClusterBucketName);
    targetBucket.setAcl(jobworkerDefaultAcls);
    return Pair.of(sourceBucket, targetBucket);
  }

  private static List<OzoneAcl> getJobworkerDenyAcls() throws IOException {
    return Arrays.asList(
        OzoneAcl.of(USER, jobworkerUgi.getUserName(), ACCESS, ACLType.NONE),
        OzoneAcl.of(GROUP, jobworkerUgi.getPrimaryGroupName(), ACCESS, ACLType.NONE));
  }

  private OmBucketReplicationInfo createBucketReplication(OzoneBucket sourceBucket, OzoneBucket targetBucket,
      String targetServiceId) throws IOException {
    OmBucketReplicationArgs bucketReplicationArgs = OmBucketReplicationArgs.newBuilder()
        .setVolumeName(sourceBucket.getVolumeName())
        .setBucketName(sourceBucket.getName())
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetBucket.getVolumeName())
        .setTargetBucketName(targetBucket.getName())
        .build();

    sourceClusterClient.getProxy().createBucketReplication(
        bucketReplicationArgs.getVolumeName(),
        bucketReplicationArgs.getBucketName(),
        bucketReplicationArgs.getTargetServiceId(),
        bucketReplicationArgs.getTargetVolumeName(),
        bucketReplicationArgs.getTargetBucketName());

    OmBucketReplicationInfo bucketReplicationInfo = sourceCluster.getOMLeader().getBucketReplicationManager()
        .getBucketReplication(bucketReplicationArgs);
    assertNotNull(bucketReplicationInfo);
    return bucketReplicationInfo;
  }

  /**
   * Creates a bucket replication info that is not persisted in the OM, only used to build the commands.
   */
  private static OmBucketReplicationInfo newBucketReplicationInfo(OzoneBucket sourceBucket, OzoneBucket targetBucket,
      BucketReplicationStage bucketReplicationStage) {
    return OmBucketReplicationInfo.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setVolumeName(sourceBucket.getVolumeName())
        .setBucketName(sourceBucket.getName())
        .setTargetServiceId(TARGET_OM_SERVICE_ID)
        .setTargetVolumeName(targetBucket.getVolumeName())
        .setTargetBucketName(targetBucket.getName())
        .setBucketReplicationStage(bucketReplicationStage)
        .setBucketReplicationStatus(BucketReplicationStatus.STARTING)
        .setCreationTime(Time.now())
        .setModificationTime(Time.now())
        .setObjectID(1L)
        .setUpdateID(1L)
        .build();
  }

  private static InitialBatchReplicationTaskCommand newInitialBatchReplicationTaskCommand(String snapshotName) {
    return new InitialBatchReplicationTaskCommand.Builder()
        .setSourceSnapshot(snapshotName)
        .setSnapshotKeyPrefix(OmSnapshotManager.getSnapshotPrefix(snapshotName))
        .setStartKey("")
        .setNumOfEntries(10)
        .build();
  }

  private static IncrementalReplicationTaskCommand.Builder newIncrementalReplicationTaskCommand(String fromSnapshot,
      String toSnapshot, String token, int pageSize) {
    return new IncrementalReplicationTaskCommand.Builder()
        .setFromSnapshot(fromSnapshot)
        .setToSnapshot(toSnapshot)
        .setToken(token)
        .setPageSize(pageSize)
        .setDisableNativeDiff(false)
        .setForceFullDiff(false);
  }

  /**
   * Creates the base snapshot, creates keys, creates the current snapshot and waits until the snapdiff
   * between the snapshots is done.
   * @return the base snapshot name and the current snapshot name.
   */
  private String[] createSnapshotsWithKeysAndWaitForSnapdiff(OzoneBucket sourceBucket, OzoneBucket targetBucket,
      int keyCount) throws Exception {
    String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(TARGET_OM_SERVICE_ID,
        targetBucket.getVolumeName(), targetBucket.getName());
    createSnapshotAndWait(sourceBucket, baseSnapshotName);

    for (int i = 1; i <= keyCount; i++) {
      createFileKey(sourceBucket, "key-" + i);
    }

    String currentSnapshot = baseSnapshotName + "-" + Time.now();
    createSnapshotAndWait(sourceBucket, currentSnapshot);

    triggerSnapdiffAndWait(sourceBucket, baseSnapshotName, currentSnapshot);
    return new String[] {baseSnapshotName, currentSnapshot};
  }

  private OzoneKeyDetails createFileKey(OzoneBucket bucket, String keyName)
      throws IOException {
    byte[] value = RandomStringUtils.secure().nextAscii(10240).getBytes(UTF_8);
    return createFileKey(bucket, keyName, DEFAULT_REPLICATION_CONFIG,
        value, DEFAULT_METADATA, DEFAULT_TAGS);
  }

  private OzoneKeyDetails createFileKey(OzoneBucket bucket, String keyName, ReplicationConfig replicationConfig,
      byte[] data, Map<String, String> metadata, Map<String, String> tags) throws IOException {
    try (OzoneOutputStream fileKey = bucket.createKey(keyName, data.length, replicationConfig, metadata, tags)) {
      fileKey.write(data);
    }
    return bucket.getKey(keyName);
  }

  private byte[] readKeyContent(OzoneKeyDetails key) throws IOException {
    try (OzoneInputStream keyInputStream = key.getContent();
         ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
      byte[] readBuf = new byte[1024];
      int readLen;
      while ((readLen = keyInputStream.read(readBuf)) > 0) {
        bos.write(readBuf, 0, readLen);
      }
      return bos.toByteArray();
    }
  }

  /**
   * Set the space quota of the bucket so that only the given number of keys similar to the sample key
   * can be created. OM checks the quota against the space of a full pre-allocated block when the key is
   * opened, but only the actual key size is used once the key is committed.
   */
  private static void setSpaceQuotaForKeys(OzoneBucket bucket, OzoneKey sampleKey, int numOfKeys)
      throws IOException {
    long preAllocatedSpace = QuotaUtil.getReplicatedSize(targetCluster.getOMLeader().getScmBlockSize(),
        sampleKey.getReplicationConfig());
    long keySpace = QuotaUtil.getReplicatedSize(sampleKey.getDataSize(), sampleKey.getReplicationConfig());
    bucket.setQuota(OzoneQuota.getOzoneQuota(preAllocatedSpace + (numOfKeys - 1) * keySpace,
        OzoneConsts.QUOTA_RESET));
  }

  private static List<OzoneAcl> getKeyAcls(OzoneClient client, OzoneBucket bucket, String keyName)
      throws IOException {
    return client.getObjectStore().getAcl(new OzoneObjInfo.Builder()
        .setVolumeName(bucket.getVolumeName())
        .setBucketName(bucket.getName())
        .setKeyName(keyName)
        .setResType(ResourceType.KEY)
        .setStoreType(StoreType.OZONE)
        .build());
  }

  private static int countKeys(OzoneBucket bucket) throws IOException {
    Iterator<? extends OzoneKey> iterator = bucket.listKeys(null);
    int count = 0;
    while (iterator.hasNext()) {
      iterator.next();
      count++;
    }
    return count;
  }

  private List<String> listSnapshotKeyNames(OzoneBucket sourceBucket, String snapshotKeyPrefix) throws IOException {
    List<String> keyNames = new ArrayList<>();
    String prevKey = "";
    while (true) {
      List<OzoneKey> keys = sourceClusterClient.getProxy().listKeys(sourceBucket.getVolumeName(),
          sourceBucket.getName(), snapshotKeyPrefix, prevKey, 100);
      if (keys.isEmpty()) {
        return keyNames;
      }
      keys.forEach(key -> keyNames.add(key.getName()));
      prevKey = keys.get(keys.size() - 1).getName();
    }
  }

  private void sendBucketReplicationTaskCommand(OzoneManager omLeader,
      OmBucketReplicationInfo bucketReplicationInfo,
      BucketReplicationStage bucketReplicationStage,
      InitialBatchReplicationTaskCommand initialBatchReplicationTaskCommand,
      IncrementalReplicationTaskCommand incrementalReplicationTaskCommand) throws IOException {
    UUID jobworkerUuid = jobworker.getJobworkerDetails().getUuid();

    OMJobworkerCommandManager commandManager = omLeader.getOMJobworkerCommandManager();

    BucketReplicationTaskCommand.Builder builder = new BucketReplicationTaskCommand.Builder()
        .setReplicationId(bucketReplicationInfo.getId())
        .setTaskId(HddsIdFactory.getLongId())
        .setCommandId(HddsIdFactory.getLongId())
        .setSourceOmServiceId(SOURCE_OM_SERVICE_ID)
        .setSourceVolume(bucketReplicationInfo.getVolumeName())
        .setSourceBucket(bucketReplicationInfo.getBucketName())
        .setTargetOmServiceId(bucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStage(bucketReplicationStage);

    if (bucketReplicationStage.equals(BucketReplicationStage.BATCH_REPLICATION)) {
      builder.setInitialBatchReplicationTaskCommand(initialBatchReplicationTaskCommand);
    } else {
      builder.setIncrementalReplicationTaskCommand(incrementalReplicationTaskCommand);
    }

    commandManager.sendCommand(jobworkerUuid, builder.build());
  }

  private void splitAndSendIncrementalCommands(OzoneBucket sourceBucket,
      OmBucketReplicationInfo bucketReplicationInfo, String previousSnapshotName, String currentSnapshotName,
      OzoneManager sourceClusterOMLeader, int splitSize, int expectedCommandsCount)
      throws Exception {
    // Each command is a single snapdiff page, identified by the token used to get the page ("" for the first page)
    String pageToken = "";
    int commandSent = 0;
    while (true) {
      SnapshotDiffResponse snapshotDiffResponse = sourceClusterClient.getObjectStore().snapshotDiff(
          sourceBucket.getVolumeName(), sourceBucket.getName(), previousSnapshotName, currentSnapshotName,
          pageToken, splitSize);
      assertEquals(DONE, snapshotDiffResponse.getJobStatus());
      List<?> diffList = snapshotDiffResponse.getSnapshotDiffReport().getDiffList();
      if (diffList.isEmpty()) {
        break;
      }
      LOG.info("Diff size: {}, First diff: {}, Last diff: {}", diffList.size(), diffList.get(0),
          diffList.get(diffList.size() - 1));
      sendBucketReplicationTaskCommand(sourceClusterOMLeader, bucketReplicationInfo,
          BucketReplicationStage.INCREMENTAL_REPLICATION, null,
          newIncrementalReplicationTaskCommand(previousSnapshotName, currentSnapshotName, pageToken,
              diffList.size()).build());
      commandSent++;
      // The token is null for the last page
      pageToken = snapshotDiffResponse.getSnapshotDiffReport().getToken();
      if (StringUtils.isEmpty(pageToken)) {
        break;
      }
    }
    assertEquals(expectedCommandsCount, commandSent);
  }

  private static void awaitSuccessfulCommands(TestBucketReplicationTaskCommandListener spyListener,
      int expectedSuccessfulCommandCount) throws Exception {
    await(90_000, 1000, () -> {
      if (spyListener.getFailedCommandCount() > 0) {
        throw new RuntimeException("Failed command encountered");
      }
      return spyListener.getSuccessfulCommandCount() == expectedSuccessfulCommandCount;
    });
  }

  private void validateReplicatedKeys(OzoneBucket targetBucket, Map<String, OzoneKey> expectedCreatedKeys,
      int expectedCreateKeyCount) throws Exception {
    Iterator<? extends OzoneKey> iterator = targetBucket.listKeys(null);
    Map<String, OzoneKey> replicatedKeys = new HashMap<>();
    while (iterator.hasNext()) {
      OzoneKey next = iterator.next();
      replicatedKeys.put(next.getName(), next);
    }

    assertEquals(expectedCreateKeyCount, replicatedKeys.size());
    // ListKeys do not return tags and metadata, need to use get the key one-by-one
    refreshAllKeys(targetBucket, replicatedKeys);
    assertKeysSame(expectedCreatedKeys, replicatedKeys);
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private void validateCommandsAndLastExecution(TestBucketReplicationTaskCommandListener spyListener,
      OmBucketReplicationInfo bucketReplicationInfo, BucketReplicationStageProto bucketReplicationStage,
      int expectedSentCommandCount, int expectedFailedCommandCount, int expectedReplicatedKeyCount,
      int expectedFailedKeyCount) {
    assertEquals(expectedSentCommandCount, spyListener.getSentCommandCount());
    assertEquals(expectedFailedCommandCount, spyListener.getFailedCommandCount());
    CommandExecutionResultsProto lastExecutionResults = spyListener.getLastExecutionResults();
    assertNotNull(lastExecutionResults);
    BucketReplicationTaskResultsProto bucketReplicationTaskResults =
        lastExecutionResults.getBucketReplicationTaskResults();
    assertEquals(bucketReplicationInfo.getId(), bucketReplicationTaskResults.getReplicationId());
    assertEquals(bucketReplicationStage, bucketReplicationTaskResults.getBucketReplicationStage());
    switch (bucketReplicationStage) {
    case BATCH_REPLICATION:
      assertFalse(bucketReplicationTaskResults.hasIncrementalReplicationResults());
      assertTrue(bucketReplicationTaskResults.hasInitialBatchReplicationResults());
      InitialBatchReplicationResultsProto initialBatchReplicationResultsProto =
          bucketReplicationTaskResults.getInitialBatchReplicationResults();

      assertEquals(expectedFailedKeyCount, initialBatchReplicationResultsProto.getFailedKeysCount());
      assertEquals(expectedReplicatedKeyCount, initialBatchReplicationResultsProto.getReplicatedKeyCount());
      break;
    case INCREMENTAL_REPLICATION:
      assertFalse(bucketReplicationTaskResults.hasInitialBatchReplicationResults());
      assertTrue(bucketReplicationTaskResults.hasIncrementalReplicationResults());
      IncrementalReplicationResultsProto incrementalReplicationResultsProto =
          bucketReplicationTaskResults.getIncrementalReplicationResults();

      assertEquals(expectedReplicatedKeyCount, incrementalReplicationResultsProto.getReplicatedDiffCount());
      assertEquals(expectedFailedKeyCount, incrementalReplicationResultsProto.getFailedDiffsCount());
      break;
    default:
      fail("Unsupported bucket replication stage " + bucketReplicationStage);
    }
  }

  private static void assertCommandFailedWithoutResults(TestBucketReplicationTaskCommandListener spyListener,
      CommandResultCode expectedResultCode) {
    assertEquals(1, spyListener.getFailedCommandCount());
    assertEquals(0, spyListener.getSuccessfulCommandCount());
    assertFalse(spyListener.getLastExecutionResults().hasBucketReplicationTaskResults());
    assertEquals(expectedResultCode, spyListener.getLastStatusInfo().getResultCode());
  }

  private static BucketReplicationTaskResultsProto assertPartialReplications(
      TestBucketReplicationTaskCommandListener spyListener) {
    assertEquals(1, spyListener.getFailedCommandCount());
    assertEquals(0, spyListener.getSuccessfulCommandCount());
    assertEquals(CommandResultCode.PARTIAL_REPLICATIONS, spyListener.getLastStatusInfo().getResultCode());
    CommandExecutionResultsProto lastExecutionResults = spyListener.getLastExecutionResults();
    assertNotNull(lastExecutionResults);
    return lastExecutionResults.getBucketReplicationTaskResults();
  }

  /**
   * Create a snapshot on the source bucket and wait until it's active.
   */
  private void createSnapshotAndWait(OzoneBucket sourceBucket, String snapshotName) throws Exception {
    sourceClusterClient.getObjectStore().createSnapshot(sourceBucket.getVolumeName(),
        sourceBucket.getName(), snapshotName);
    waitForSnapshotStatus(sourceBucket, snapshotName, SnapshotStatus.SNAPSHOT_ACTIVE);
  }

  /**
   * Delete a snapshot on the source bucket and wait until it's deleted.
   */
  private void deleteSnapshotAndWait(OzoneBucket sourceBucket, String snapshotName) throws Exception {
    sourceClusterClient.getObjectStore().deleteSnapshot(sourceBucket.getVolumeName(),
        sourceBucket.getName(), snapshotName);
    waitForSnapshotStatus(sourceBucket, snapshotName, SnapshotStatus.SNAPSHOT_DELETED);
  }

  private void waitForSnapshotStatus(OzoneBucket sourceBucket, String snapshotName, SnapshotStatus status)
      throws Exception {
    await(30_000, 1000, () -> {
      try {
        OzoneSnapshot ozoneSnapshot = sourceClusterClient.getObjectStore().getSnapshotInfo(
            sourceBucket.getVolumeName(), sourceBucket.getName(), snapshotName);
        return ozoneSnapshot.getSnapshotStatus().equals(status.name());
      } catch (OMException e) {
        if (e.getResult().equals(ResultCodes.KEY_NOT_FOUND) || e.getResult().equals(ResultCodes.FILE_NOT_FOUND)) {
          return false;
        }
        throw new RuntimeException(e);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });
  }

  /**
   * Submit the snapdiff job between the snapshots and wait until it's done.
   */
  @SuppressWarnings("deprecation")
  private void triggerSnapdiffAndWait(OzoneBucket sourceBucket, String fromSnapshotName, String toSnapshotName)
      throws Exception {
    await(30_000, 1000, () -> {
      try {
        // This submits the snapdiff job if it does not exist yet
        SnapshotDiffResponse snapshotDiffResponse = sourceClusterClient.getObjectStore().snapshotDiff(
            sourceBucket.getVolumeName(), sourceBucket.getName(), fromSnapshotName, toSnapshotName, null, 1,
            false, false);
        LOG.info("Snapdiff job between {} and {} has status {}", fromSnapshotName, toSnapshotName,
            snapshotDiffResponse.getJobStatus());
        if (snapshotDiffResponse.getJobStatus().equals(REJECTED) ||
            snapshotDiffResponse.getJobStatus().equals(FAILED) ||
            snapshotDiffResponse.getJobStatus().equals(CANCELLED)) {
          fail("Unexpected snapdiff job status " + snapshotDiffResponse.getJobStatus());
        }
        return snapshotDiffResponse.getJobStatus().equals(DONE);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });
  }

  private void refreshAllKeys(OzoneBucket ozoneBucket, Map<String, OzoneKey> ozoneKeys) {
    ozoneKeys.replaceAll((k, v) -> {
      try {
        return ozoneBucket.getKey(k);
      } catch (IOException e) {
        fail("Expected key " + k + " does not exist in bucket " + ozoneBucket.getName());
      }
      return null;
    });
  }

  private void assertKeysSame(Map<String, OzoneKey> sourceKeys, Map<String, OzoneKey> targetKeys) {
    assertEquals(sourceKeys.size(), targetKeys.size());
    for (Map.Entry<String, OzoneKey> sourceKeyEntry : sourceKeys.entrySet()) {
      final OzoneKey sourceKey = sourceKeyEntry.getValue();
      final OzoneKey targetKey = targetKeys.get(sourceKeyEntry.getKey());
      assertTrue(BucketReplicationTaskCommandHandler.isKeyDetailsSame(sourceKey, targetKey),
          "source key " + sourceKey.getName() +
              " and target key " + targetKey.getName() + " should be the same");
    }
  }
}
