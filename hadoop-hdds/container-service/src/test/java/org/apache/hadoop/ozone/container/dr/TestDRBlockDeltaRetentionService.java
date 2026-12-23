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

package org.apache.hadoop.ozone.container.dr;

import static org.apache.hadoop.ozone.container.common.impl.ContainerImplTestUtils.newContainerSet;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.UUID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.utils.BackgroundTaskQueue;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.utils.StorageVolumeUtil;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.RoundRobinVolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests periodic retention cleanup for source-side DR block deltas.
 */
class TestDRBlockDeltaRetentionService {
  @TempDir
  private Path tempDir;

  @Test
  void doesNotScheduleTaskUntilContainerSetLoaded() {
    OzoneConfiguration conf = new OzoneConfiguration();
    ContainerSet containerSet = newContainerSet(10);
    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet, Collections.emptyList(), conf, Duration.ofHours(6),
        1000);

    BackgroundTaskQueue queue = service.getTasks();

    assertTrue(queue.isEmpty());
    containerSet.markContainerSetLoaded();
    queue = service.getTasks();
    assertEquals(1, queue.size());
  }

  @Test
  void doesNotScheduleTaskAfterShutdown() {
    OzoneConfiguration conf = new OzoneConfiguration();
    ContainerSet containerSet = newContainerSet(10);
    containerSet.markContainerSetLoaded();
    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet, Collections.emptyList(), conf, Duration.ofHours(6),
        1000);

    service.shutdown();

    assertTrue(service.getTasks().isEmpty());
  }

  @Test
  void deletesOldDeltasForClosedV3Container() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    assertTrue(data.hasSchema(OzoneConsts.SCHEMA_V3));
    container.close();
    putDelta(conf, data, deltaRecord(1L, 2L, 10L, 5L, 1000L));
    putDelta(conf, data, deltaRecord(1L, 3L, 11L, 6L, 2000L));

    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet(container), Collections.singletonList(data.getVolume()),
        conf, Duration.ofHours(6), 1000);

    DRBlockDeltaRetentionService.RetentionStats stats =
        service.runOnceForTesting(Duration.ofHours(7).toMillis());

    assertEquals(1, stats.getDeletedContainers());
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
    }
  }

  @Test
  void keepsRecentDeltasForClosedV3Container() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    container.close();
    putDelta(conf, data, deltaRecord(1L, 2L, 10L, 5L,
        Duration.ofHours(6).toMillis()));

    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet(container), Collections.singletonList(data.getVolume()),
        conf, Duration.ofHours(6), 1000);

    DRBlockDeltaRetentionService.RetentionStats stats =
        service.runOnceForTesting(Duration.ofHours(7).toMillis());

    assertEquals(1, stats.getSkippedRecentContainers());
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
    }
  }

  @Test
  void scansCompleteV3ContainerBeforeCleanupDecision() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    container.close();
    putDelta(conf, data, deltaRecord(1L, 2L, 10L, 5L, 1000L));
    putDelta(conf, data, deltaRecord(1L, 3L, 11L, 6L, 2000L));
    putDelta(conf, data, deltaRecord(1L, 4L, 12L, 7L,
        Duration.ofHours(6).toMillis()));

    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet(container), Collections.singletonList(data.getVolume()),
        conf, Duration.ofHours(6), 2);

    DRBlockDeltaRetentionService.RetentionStats stats =
        service.runOnceForTesting(Duration.ofHours(7).toMillis());

    assertEquals(3, stats.getScannedRecords());
    assertEquals(1, stats.getSkippedRecentContainers());
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(4L, 12L)));
    }
  }

  @Test
  void resumesV3ScanAfterContainerLargerThanRecordLimit() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer openContainer = createContainer(conf, 1L);
    KeyValueContainer closedContainer = createContainer(conf, 2L);
    KeyValueContainerData openData = openContainer.getContainerData();
    KeyValueContainerData closedData = closedContainer.getContainerData();
    closedContainer.close();
    putDelta(conf, openData, deltaRecord(1L, 2L, 10L, 5L, 1000L));
    putDelta(conf, openData, deltaRecord(1L, 3L, 11L, 6L, 1000L));
    putDelta(conf, openData, deltaRecord(1L, 4L, 12L, 7L, 1000L));
    putDelta(conf, closedData, deltaRecord(2L, 2L, 10L, 5L, 1000L));

    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet(openContainer, closedContainer),
        Collections.singletonList(openData.getVolume()), conf,
        Duration.ofHours(6), 2);

    service.runOnceForTesting(Duration.ofHours(7).toMillis());
    DRBlockDeltaRetentionService.RetentionStats stats =
        service.runOnceForTesting(Duration.ofHours(7).toMillis());

    assertEquals(1, stats.getDeletedContainers());
    try (DBHandle db = BlockUtils.getDB(closedData, conf)) {
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(closedData.getDRBlockDeltaKey(2L, 10L)));
    }
  }

  @Test
  void deletesOldDeltasForQuasiClosedV3Container() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    container.quasiClose();
    putDelta(conf, data, deltaRecord(1L, 2L, 10L, 5L, 1000L));

    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet(container), Collections.singletonList(data.getVolume()),
        conf, Duration.ofHours(6), 1000);

    DRBlockDeltaRetentionService.RetentionStats stats =
        service.runOnceForTesting(Duration.ofHours(7).toMillis());

    assertEquals(1, stats.getDeletedContainers());
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
    }
  }

  @Test
  void deletesDeltasForMissingV3Container() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    putDelta(conf, data, deltaRecord(1L, 2L, 10L, 5L, 1000L));
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      db.getStore().getMetadataTable().put(
          data.getDRLatestEofBcsIdKey(), 2L);
    }
    ContainerSet containerSet = newContainerSet(10);
    containerSet.markContainerSetLoaded();

    DRBlockDeltaRetentionService service = new DRBlockDeltaRetentionService(
        containerSet, Collections.singletonList(data.getVolume()),
        conf, Duration.ofHours(6), 1000);

    DRBlockDeltaRetentionService.RetentionStats stats =
        service.runOnceForTesting(Duration.ofHours(7).toMillis());

    assertEquals(1, stats.getDeletedMissingContainers());
    assertEquals(1, stats.getDeletedContainers());
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNull(db.getStore().getMetadataTable().get(
          data.getDRLatestEofBcsIdKey()));
    }
  }

  private void putDelta(OzoneConfiguration conf, KeyValueContainerData data,
      DRBlockDeltaRecord delta) throws IOException {
    try (DBHandle db = BlockUtils.getDB(data, conf);
         BatchOperation batch =
             db.getStore().getBatchHandler().initBatchOperation()) {
      db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
          data.getDRBlockDeltaKey(delta.getBlockCommitSequenceId(),
              delta.getLocalID()), delta);
      db.getStore().getBatchHandler().commitBatchOperation(batch);
    }
  }

  private static DRBlockDeltaRecord deltaRecord(long containerID,
      long blockCommitSequenceId, long localID, long committedLength,
      long putBlockTime) {
    return new DRBlockDeltaRecord(containerID, blockCommitSequenceId, localID,
        committedLength, putBlockTime,
        ContainerProtos.BlockData.newBuilder()
            .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder()
                .setContainerID(containerID)
                .setLocalID(localID)
                .setBlockCommitSequenceId(blockCommitSequenceId))
            .setSize(committedLength)
            .build());
  }

  private ContainerSet containerSet(KeyValueContainer... containers)
      throws IOException {
    ContainerSet containerSet = newContainerSet(10);
    for (KeyValueContainer container : containers) {
      containerSet.addContainer(container);
    }
    containerSet.markContainerSetLoaded();
    return containerSet;
  }

  private KeyValueContainer createContainer(OzoneConfiguration conf,
      long containerID) throws IOException {
    HddsVolume volume = new HddsVolume.Builder(
        Files.createDirectory(tempDir.resolve("volume-" + containerID))
            .toString())
        .conf(conf)
        .build();
    MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    when(volumeSet.getVolumesList()).thenReturn(Collections.singletonList(
        volume));
    StorageVolumeUtil.getHddsVolumesList(volumeSet.getVolumesList())
        .forEach(hddsVolume -> hddsVolume.setDbParentDir(tempDir.toFile()));
    RoundRobinVolumeChoosingPolicy policy =
        mock(RoundRobinVolumeChoosingPolicy.class);
    when(policy.chooseVolume(any(), anyLong()))
        .thenReturn(volume);
    KeyValueContainerData data = new KeyValueContainerData(containerID,
        ContainerLayoutVersion.FILE_PER_BLOCK, 1024L * 1024L,
        UUID.randomUUID().toString(), UUID.randomUUID().toString());
    KeyValueContainer container = new KeyValueContainer(data, conf);
    container.create(volumeSet, policy, OzoneConsts.OZONE);
    return container;
  }
}
