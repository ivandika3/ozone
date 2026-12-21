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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.UUID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.ServerUtils;
import org.apache.hadoop.hdds.utils.db.DBConfigFromFile;
import org.apache.hadoop.hdds.utils.db.cache.CacheKey;
import org.apache.hadoop.hdds.utils.db.cache.CacheValue;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.OmTestManagers;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStatus;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.request.OMRequestTestUtils;
import org.apache.hadoop.ozone.om.sync.BucketReplicationCoordinator.BucketReplicationRunner.Status;
import org.apache.hadoop.util.Time;
import org.apache.ozone.test.OzoneTestBase;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Test class for {@link BucketReplicationCoordinator}.
 */
@Timeout(150)
public class TestBucketReplicationCoordinator extends OzoneTestBase {

  @TempDir
  private static File testDir;
  private static OzoneManager ozoneManager;
  private static OMMetadataManager metadataManager;

  @BeforeAll
  public static void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    System.setProperty(DBConfigFromFile.CONFIG_DIR, OM_KEY_PREFIX);
    ServerUtils.setOzoneMetaDirPath(conf, testDir.toString());
    OmTestManagers omTestManagers = new OmTestManagers(conf);
    ozoneManager = omTestManagers.getOzoneManager();
    metadataManager = omTestManagers.getMetadataManager();
  }

  @AfterAll
  public static void cleanup() throws Exception {
    if (ozoneManager.stop()) {
      ozoneManager.join();
    }
  }

  @Test
  public void testStop() throws Exception {
    String sourceVolume = getTestName().toLowerCase() + "-source-volume";
    String sourceBucket = getTestName().toLowerCase() + "-source-bucket";
    String targetVolume = getTestName().toLowerCase() + "-target-volume";
    String targetBucket = getTestName().toLowerCase() + "-target-bucket";
    OMRequestTestUtils.addVolumeAndBucketToDB(sourceVolume, sourceBucket, metadataManager);

    OmBucketReplicationInfo bucketReplicationInfo = OmBucketReplicationInfo.newBuilder()
        .setId(UUID.randomUUID().toString())
        .setVolumeName(sourceVolume)
        .setBucketName(sourceBucket)
        // Setting the target service as the source service to ensure the OzoneClientProvider will not block
        .setTargetServiceId(ozoneManager.getOMServiceId())
        .setTargetVolumeName(targetVolume)
        .setTargetBucketName(targetBucket)
        .setBucketReplicationStatus(BucketReplicationStatus.RUNNING)
        .setBucketReplicationStage(BucketReplicationStage.BATCH_REPLICATION)
        .setCreationTime(Time.now())
        .setModificationTime(Time.now())
        .setObjectID(1L)
        .setUpdateID(1L)
        .build();
    String bucketReplicationKey = metadataManager.getBucketReplicationKey(sourceVolume, sourceBucket,
        bucketReplicationInfo.getTargetServiceId(), targetVolume, targetBucket);
    metadataManager.getBucketReplicationInfoTable().addCacheEntry(
        new CacheKey<>(bucketReplicationKey), CacheValue.get(1L, bucketReplicationInfo));

    BucketReplicationCoordinator coordinator = BucketReplicationCoordinator.create(ozoneManager,
        bucketReplicationInfo);
    assertTrue(coordinator.isReplicationTaskRunning());

    coordinator.stop();
    assertFalse(coordinator.isReplicationTaskRunning());
    assertEquals(Status.STOPPED, coordinator.getReplicationTaskStatus());

    // The coordinator can be started again after it is stopped
    coordinator.start(bucketReplicationInfo);
    assertTrue(coordinator.isReplicationTaskRunning());
    coordinator.stop();
    assertEquals(Status.STOPPED, coordinator.getReplicationTaskStatus());
  }
}
