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

import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.util.List;
import java.util.TreeSet;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmTestManagers;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.helpers.OmVolumeArgs;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.OzoneTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link BucketReplicationManagerImpl}.
 *
 */
public class TestBucketReplicationManagerImpl extends OzoneTestBase {

  @TempDir
  private static File testDir;
  private static OzoneManager ozoneManager;
  private static OMMetadataManager metadataManager;
  private static BucketReplicationManager bucketReplicationManager;
  private static OzoneManagerProtocol writeClient;

  @BeforeAll
  public static void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    System.setProperty(DBConfigFromFile.CONFIG_DIR, OM_KEY_PREFIX);
    ServerUtils.setOzoneMetaDirPath(conf, testDir.toString());
    OmTestManagers omTestManagers = new OmTestManagers(conf);
    ozoneManager = omTestManagers.getOzoneManager();
    metadataManager = omTestManagers.getMetadataManager();
    bucketReplicationManager = ozoneManager.getBucketReplicationManager();
    writeClient = omTestManagers.getWriteClient();
  }

  @AfterAll
  public static void cleanup() throws Exception {
    if (ozoneManager.stop()) {
      ozoneManager.join();
    }
  }

  @Test
  void testCreateBucketReplicationVolumeNotExists() throws Exception {
    String volumeName = getTestName().toLowerCase() + "-source-vol";
    String bucketName = getTestName().toLowerCase() + "-source-buck";
    String targetServiceId = getTestName().toLowerCase() + "-target-service-id";
    String targetVolumeName = getTestName().toLowerCase() + "-target-vol";
    String targetBucketName = getTestName().toLowerCase() + "-target-buck";

    OmBucketReplicationArgs args = OmBucketReplicationArgs
        .newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();

    OMException omException = assertThrows(OMException.class, () -> {
      writeClient.createBucketReplication(args);
    });
    assertEquals(ResultCodes.VOLUME_NOT_FOUND, omException.getResult());
  }

  @Test
  void testCreateBucketReplicationBucketNotExists() throws Exception {
    String volumeName = getTestName().toLowerCase() + "-source-vol";
    String bucketName = getTestName().toLowerCase() + "-source-buck";
    String targetServiceId = getTestName().toLowerCase() + "-target-service-id";
    String targetVolumeName = getTestName().toLowerCase() + "-target-vol";
    String targetBucketName = getTestName().toLowerCase() + "-target-buck";

    createVolume(volumeName);

    OmBucketReplicationArgs args = OmBucketReplicationArgs
        .newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();

    OMException omException = assertThrows(OMException.class, () -> {
      writeClient.createBucketReplication(args);
    });
    assertEquals(ResultCodes.BUCKET_NOT_FOUND, omException.getResult());
  }

  @Test
  void testCreateBucketReplicationAlreadyExists() throws Exception {
    String volumeName = getTestName().toLowerCase() + "-source-vol";
    String bucketName = getTestName().toLowerCase() + "-source-buck";
    String targetServiceId = getTestName().toLowerCase() + "-target-service-id";
    String targetVolumeName = getTestName().toLowerCase() + "-target-vol";
    String targetBucketName = getTestName().toLowerCase() + "-target-buck";

    createVolume(volumeName);
    createBucket(volumeName, bucketName);

    OmBucketReplicationArgs args = OmBucketReplicationArgs
        .newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();

    writeClient.createBucketReplication(args);

    String bucketReplicationKey = metadataManager.getBucketReplicationKey(
        volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);
    OmBucketReplicationInfo bucketReplicationInfo = ozoneManager.getMetadataManager().getBucketReplicationInfoTable()
        .get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);

    assertEquals(volumeName, bucketReplicationInfo.getVolumeName());
    assertEquals(bucketName, bucketReplicationInfo.getBucketName());
    assertEquals(targetServiceId, bucketReplicationInfo.getTargetServiceId());
    assertEquals(targetVolumeName, bucketReplicationInfo.getTargetVolumeName());
    assertEquals(targetBucketName, bucketReplicationInfo.getTargetBucketName());

    assertEquals(BucketReplicationStatus.STARTING, bucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(BucketReplicationStage.BATCH_REPLICATION, bucketReplicationInfo.getBucketReplicationStage());

    OMException omException = assertThrows(OMException.class, () -> writeClient.createBucketReplication(args));
    assertEquals(ResultCodes.BUCKET_REPLICATION_ALREADY_EXISTS, omException.getResult());
  }

  @Test
  void testCreateBucketReplication() throws Exception {
    String volumeName = getTestName().toLowerCase() + "-source-vol";
    String bucketName = getTestName().toLowerCase() + "-source-buck";
    String targetServiceId = getTestName().toLowerCase() + "-target-service-id";
    String targetVolumeName = getTestName().toLowerCase() + "-target-vol";
    String targetBucketName = getTestName().toLowerCase() + "-target-buck";

    createVolume(volumeName);
    createBucket(volumeName, bucketName);

    OmBucketReplicationArgs args = OmBucketReplicationArgs
        .newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();

    writeClient.createBucketReplication(args);

    String bucketReplicationKey = metadataManager.getBucketReplicationKey(
        volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);
    OmBucketReplicationInfo bucketReplicationInfo = ozoneManager.getMetadataManager().getBucketReplicationInfoTable()
        .get(bucketReplicationKey);
    assertNotNull(bucketReplicationInfo);

    assertEquals(volumeName, bucketReplicationInfo.getVolumeName());
    assertEquals(bucketName, bucketReplicationInfo.getBucketName());
    assertEquals(targetServiceId, bucketReplicationInfo.getTargetServiceId());
    assertEquals(targetVolumeName, bucketReplicationInfo.getTargetVolumeName());
    assertEquals(targetBucketName, bucketReplicationInfo.getTargetBucketName());

    assertEquals(BucketReplicationStatus.STARTING, bucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(BucketReplicationStage.BATCH_REPLICATION, bucketReplicationInfo.getBucketReplicationStage());
  }

  @Test
  void testGetBucketReplication() throws Exception {
    String volumeName = getTestName().toLowerCase() + "-source-vol";
    String bucketName = getTestName().toLowerCase() + "-source-buck";
    String targetServiceId = getTestName().toLowerCase() + "-target-service-id";
    String targetVolumeName = getTestName().toLowerCase() + "-target-vol";
    String targetBucketName = getTestName().toLowerCase() + "-target-buck";

    createVolume(volumeName);
    createBucket(volumeName, bucketName);

    OmBucketReplicationArgs args = OmBucketReplicationArgs
        .newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();

    writeClient.createBucketReplication(args);

    OmBucketReplicationInfo bucketReplicationInfo =
        bucketReplicationManager.getBucketReplication(volumeName, bucketName, targetServiceId,
            targetVolumeName, targetBucketName);

    assertEquals(volumeName, bucketReplicationInfo.getVolumeName());
    assertEquals(bucketName, bucketReplicationInfo.getBucketName());
    assertEquals(targetServiceId, bucketReplicationInfo.getTargetServiceId());
    assertEquals(targetVolumeName, bucketReplicationInfo.getTargetVolumeName());
    assertEquals(targetBucketName, bucketReplicationInfo.getTargetBucketName());

    assertEquals(BucketReplicationStatus.STARTING, bucketReplicationInfo.getBucketReplicationStatus());
    assertEquals(BucketReplicationStage.BATCH_REPLICATION, bucketReplicationInfo.getBucketReplicationStage());

    OmBucketReplicationInfo bucketReplicationInfo2 =
        bucketReplicationManager.getBucketReplication(args);
    assertEquals(bucketReplicationInfo, bucketReplicationInfo2);
  }

  @Test
  void testListBucketReplications() throws Exception {
    // Similar to TestOmMetadataManager#testListBucketReplications
    String sourceVolumeName = getTestName().toLowerCase() + "-source-vol";
    String sourceBucketName = getTestName().toLowerCase() + "-source-buck";
    String targetServiceId1 = getTestName().toLowerCase() + "-target-service-id-1";
    String targetServiceId2 = getTestName().toLowerCase() + "-target-service-id-2";
    String targetVolumeName1 = getTestName().toLowerCase() + "-target-vol";
    String targetVolumeName2 = getTestName().toLowerCase() + "-target-vol";
    String targetBucketPrefix1 = getTestName().toLowerCase() + "-target-buck-prefix";
    String targetBucketPrefix2 = getTestName().toLowerCase() + "-target-buck-prefix";

    createVolume(sourceVolumeName);
    createBucket(sourceVolumeName, sourceBucketName);

    TreeSet<String> bucketReplicationAToService1Set = new TreeSet<>();
    TreeSet<String> bucketReplicationAToService2Set = new TreeSet<>();

    for (int i = 1; i <= 100; i++) {
      long now = Time.now();
      if (i % 2 == 0) {
        String bucketReplicationKey = metadataManager.getBucketReplicationKey(sourceVolumeName, sourceBucketName,
            targetServiceId1, targetVolumeName1, targetBucketPrefix1 + i);
        bucketReplicationAToService1Set.add(bucketReplicationKey);
        OmBucketReplicationArgs bucketReplicationArgs = OmBucketReplicationArgs.newBuilder()
            .setVolumeName(sourceVolumeName)
            .setBucketName(sourceBucketName)
            .setTargetServiceId(targetServiceId1)
            .setTargetVolumeName(targetVolumeName1)
            .setTargetBucketName(targetBucketPrefix1 + i)
            .build();
        writeClient.createBucketReplication(bucketReplicationArgs);
      } else {
        String bucketReplicationKey = metadataManager.getBucketReplicationKey(sourceVolumeName, sourceBucketName,
            targetServiceId2, targetVolumeName2, targetBucketPrefix2 + i);
        bucketReplicationAToService2Set.add(bucketReplicationKey);
        OmBucketReplicationArgs bucketReplicationArgs = OmBucketReplicationArgs.newBuilder()
            .setVolumeName(sourceVolumeName)
            .setBucketName(sourceBucketName)
            .setTargetServiceId(targetServiceId2)
            .setTargetVolumeName(targetVolumeName2)
            .setTargetBucketName(targetBucketPrefix2 + i)
            .build();
        writeClient.createBucketReplication(bucketReplicationArgs);
      }
    }

    // List all buckets with have prefix "targetBucketOnePrefix"
    String prefix1 = targetServiceId1 + OM_KEY_PREFIX + targetVolumeName1 + OM_KEY_PREFIX + targetBucketPrefix1;
    List<OmBucketReplicationInfo> omBucketReplicationInfoList =
        bucketReplicationManager.listBucketReplications(sourceVolumeName, sourceBucketName, null, prefix1, 100);
    assertEquals(50, omBucketReplicationInfoList.size());

    String startBucketReplication = prefix1 + 10;
    omBucketReplicationInfoList =
        bucketReplicationManager.listBucketReplications(sourceVolumeName, sourceBucketName, startBucketReplication,
            prefix1, 100);

    String prefix1BucketReplicationKey = metadataManager.getBucketReplicationKey(
        sourceVolumeName, sourceBucketName, targetServiceId1, targetVolumeName1, targetBucketPrefix1 + 10);
    assertEquals(bucketReplicationAToService1Set.tailSet(prefix1BucketReplicationKey).size() - 1,
        omBucketReplicationInfoList.size());

    startBucketReplication = prefix1 + 38;
    prefix1BucketReplicationKey = metadataManager.getBucketReplicationKey(
        sourceVolumeName, sourceBucketName, targetServiceId1, targetVolumeName1, targetBucketPrefix1 + 38);
    omBucketReplicationInfoList =
        bucketReplicationManager.listBucketReplications(sourceVolumeName, sourceBucketName, startBucketReplication,
            prefix1, 100);

    assertEquals(bucketReplicationAToService1Set.tailSet(prefix1BucketReplicationKey).size() - 1,
        omBucketReplicationInfoList.size());

    String prefix2 = targetServiceId2 + OM_KEY_PREFIX + targetVolumeName2 + OM_KEY_PREFIX + targetBucketPrefix2;

    omBucketReplicationInfoList = bucketReplicationManager.listBucketReplications(sourceVolumeName, sourceBucketName,
        startBucketReplication, prefix2, 100);

    assertEquals(50, omBucketReplicationInfoList.size());

    // Try to get buckets by count 10,
    startBucketReplication = null;
    TreeSet<String> expectedBucketReplications = new TreeSet<>();
    for (int i = 0; i < 5; i++) {

      omBucketReplicationInfoList = bucketReplicationManager.listBucketReplications(sourceVolumeName,
          sourceBucketName, startBucketReplication, prefix2, 10);

      assertEquals(10, omBucketReplicationInfoList.size());

      for (OmBucketReplicationInfo bucketReplicationInfo : omBucketReplicationInfoList) {
        String bucketReplicationKey = metadataManager.getBucketReplicationKey(
            bucketReplicationInfo.getVolumeName(),
            bucketReplicationInfo.getBucketName(),
            bucketReplicationInfo.getTargetServiceId(),
            bucketReplicationInfo.getTargetVolumeName(),
            bucketReplicationInfo.getTargetBucketName());
        expectedBucketReplications.add(bucketReplicationKey);
        startBucketReplication = bucketReplicationInfo.getTargetServiceId() + OM_KEY_PREFIX +
            bucketReplicationInfo.getTargetVolumeName() + OM_KEY_PREFIX +
            bucketReplicationInfo.getTargetBucketName();
      }
    }

    assertEquals(bucketReplicationAToService2Set, expectedBucketReplications);

    // As now we have iterated all 50 buckets, calling next time should return empty list
    omBucketReplicationInfoList = bucketReplicationManager.listBucketReplications(sourceVolumeName,
        sourceBucketName, startBucketReplication, prefix2, 10);

    assertEquals(0, omBucketReplicationInfoList.size());
  }

  @Test
  void testListBucketReplicationsUnspecifiedVolume() {
    String bucketName = getTestName().toLowerCase() + "-source-buck";

    OMException omException = assertThrows(OMException.class,
        () -> bucketReplicationManager.listBucketReplications(
            null, bucketName, null, null, 1000)
    );
    assertEquals(ResultCodes.VOLUME_NOT_FOUND, omException.getResult());
  }

  @Test
  void testListBucketReplicationsUnspecifiedBucket() {
    String volumeName = getTestName().toLowerCase() + "-source-vol";

    OMException omException = assertThrows(OMException.class,
        () -> bucketReplicationManager.listBucketReplications(
            volumeName, null, null, null, 1000)
    );
    assertEquals(ResultCodes.BUCKET_NOT_FOUND, omException.getResult());
  }

  private void createVolume(String volumeName) throws Exception {
    OmVolumeArgs volArgs =
        OmVolumeArgs.newBuilder()
            .setVolume(volumeName)
            .setAdminName("ozone")
            .setOwnerName("ozone")
            .build();
    writeClient.createVolume(volArgs);
  }

  private void createBucket(String volumeName, String bucketName) throws Exception {
    OmBucketInfo bucketInfo =
        OmBucketInfo.newBuilder()
            .setVolumeName(volumeName)
            .setBucketName(bucketName)
            .build();
    writeClient.createBucket(bucketInfo);
  }

}
