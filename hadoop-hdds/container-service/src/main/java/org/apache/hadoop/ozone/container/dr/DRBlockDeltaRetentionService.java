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

import static org.apache.hadoop.ozone.container.metadata.DatanodeSchemaThreeDBDefinition.getContainerKeyPrefix;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.utils.BackgroundService;
import org.apache.hadoop.hdds.utils.BackgroundTask;
import org.apache.hadoop.hdds.utils.BackgroundTaskQueue;
import org.apache.hadoop.hdds.utils.BackgroundTaskResult;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration;
import org.apache.hadoop.ozone.container.common.utils.StorageVolumeUtil;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodically removes old DR block deltas after source containers are closed.
 */
public class DRBlockDeltaRetentionService extends BackgroundService {
  private static final Logger LOG =
      LoggerFactory.getLogger(DRBlockDeltaRetentionService.class);

  private final ContainerSet containerSet;
  private final List<HddsVolume> hddsVolumes;
  private final ConfigurationSource conf;
  private final Duration retentionPeriod;
  private final long maxContainerSize;
  private final long maxRecordsPerRun;
  private final AtomicBoolean isShuttingDown;
  private final Map<String, Long> lastScannedV3ContainerIDs = new HashMap<>();
  private int nextV3VolumeIndex;

  public DRBlockDeltaRetentionService(ContainerSet containerSet,
      MutableVolumeSet volumeSet, ConfigurationSource conf,
      String threadNamePrefix) {
    this(containerSet, StorageVolumeUtil.getHddsVolumesList(
            volumeSet.getVolumesList()), conf,
        conf.getObject(DatanodeConfiguration.class)
            .getDrBlockDeltaRetentionPeriod(),
        conf.getObject(DatanodeConfiguration.class)
            .getDrBlockDeltaRetentionMaxRecordsPerInterval(),
        conf.getObject(DatanodeConfiguration.class)
            .getDrBlockDeltaRetentionServiceInterval(),
        threadNamePrefix);
  }

  DRBlockDeltaRetentionService(ContainerSet containerSet,
      Collection<HddsVolume> hddsVolumes, ConfigurationSource conf,
      Duration retentionPeriod, long maxRecordsPerRun) {
    this(containerSet, hddsVolumes, conf, retentionPeriod, maxRecordsPerRun,
        Duration.ofHours(1), "");
  }

  private DRBlockDeltaRetentionService(ContainerSet containerSet,
      Collection<HddsVolume> hddsVolumes, ConfigurationSource conf,
      Duration retentionPeriod, long maxRecordsPerRun, Duration interval,
      String threadNamePrefix) {
    super("DRBlockDeltaRetentionService", interval.toMillis(),
        TimeUnit.MILLISECONDS, 1, interval.toMillis(), threadNamePrefix);
    this.containerSet = containerSet;
    this.hddsVolumes = new ArrayList<>(hddsVolumes);
    this.conf = conf;
    this.retentionPeriod = retentionPeriod;
    this.maxRecordsPerRun = maxRecordsPerRun;
    this.maxContainerSize = (long) conf.getStorageSize(
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE,
        ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE_DEFAULT, StorageUnit.BYTES);
    this.isShuttingDown = new AtomicBoolean(false);
  }

  @Override
  public BackgroundTaskQueue getTasks() {
    BackgroundTaskQueue queue = new BackgroundTaskQueue();
    if (isShuttingDown.get() || !containerSet.isContainerSetLoaded()) {
      return queue;
    }
    queue.add(new RetentionTask());
    return queue;
  }

  RetentionStats runOnceForTesting(long nowMs) {
    return runOnce(nowMs);
  }

  private RetentionStats runOnce(long nowMs) {
    RetentionStats stats = new RetentionStats();
    if (isShuttingDown.get()) {
      return stats;
    }
    Map<Long, DeltaCandidate> candidates = new LinkedHashMap<>();
    // DR block deltas are only recorded for schema V3 containers.
    scanV3DeltaTables(candidates, stats);
    cleanupCandidates(candidates, stats, nowMs);
    LOG.info("DR block delta retention scan completed: scannedRecords={}, "
            + "deltaContainers={}, eligibleContainers={}, deletedContainers={}, "
            + "deletedRecords={}, deletedMissingContainers={}, "
            + "skippedOpenContainers={}, skippedRecentContainers={}, "
            + "skippedUnknownAgeContainers={}",
        stats.scannedRecords, candidates.size(), stats.eligibleContainers,
        stats.deletedContainers, stats.deletedRecords,
        stats.deletedMissingContainers, stats.skippedOpenContainers,
        stats.skippedRecentContainers, stats.skippedUnknownAgeContainers);
    return stats;
  }

  private void scanV3DeltaTables(Map<Long, DeltaCandidate> candidates,
      RetentionStats stats) {
    int startVolumeIndex = nextV3VolumeIndex;
    for (int i = 0; i < hddsVolumes.size(); i++) {
      if (isShuttingDown.get() || stats.scannedRecords >= maxRecordsPerRun) {
        return;
      }
      int volumeIndex = (startVolumeIndex + i) % hddsVolumes.size();
      HddsVolume volume = hddsVolumes.get(volumeIndex);
      File dbParentDir = volume.getDbParentDir();
      if (dbParentDir == null) {
        nextV3VolumeIndex = (volumeIndex + 1) % hddsVolumes.size();
        continue;
      }
      File dbFile = new File(dbParentDir, OzoneConsts.CONTAINER_DB_NAME);
      if (!dbFile.exists()) {
        nextV3VolumeIndex = (volumeIndex + 1) % hddsVolumes.size();
        continue;
      }
      // KeyValueContainerData is required to open the V3 container DB.
      KeyValueContainerData data = newPlaceholderContainerData(0);
      data.setSchemaVersion(OzoneConsts.SCHEMA_V3);
      data.setVolume(volume);
      data.setDbFile(dbFile);
      String dbPath = dbFile.getAbsolutePath();
      Long lastScannedV3ContainerID = lastScannedV3ContainerIDs.get(dbPath);
      try (DBHandle db = BlockUtils.getDB(data, conf);
           BlockIterator<DRBlockDeltaRecord> iterator =
               lastScannedV3ContainerID == null ?
                   db.getStore().getAllBlockDeltaIterator() :
                   db.getStore().getAllBlockDeltaIterator(
                       lastScannedV3ContainerID + 1)) {
        Long lastContainerID = null;
        Long lastCompletedContainerID = null;
        boolean stoppedAtLimit = false;
        while (!isShuttingDown.get() && iterator.hasNext()) {
          DRBlockDeltaRecord record = iterator.nextBlock();
          if (stats.scannedRecords >= maxRecordsPerRun &&
              lastContainerID != null &&
              record.getContainerID() != lastContainerID) {
            lastCompletedContainerID = lastContainerID;
            stoppedAtLimit = true;
            break;
          }
          if (lastContainerID != null &&
              record.getContainerID() != lastContainerID) {
            lastCompletedContainerID = lastContainerID;
          }
          addCandidate(candidates, record, stats, volume, dbFile);
          lastContainerID = record.getContainerID();
        }
        if (!isShuttingDown.get()) {
          if (stoppedAtLimit) {
            lastScannedV3ContainerIDs.put(dbPath, lastCompletedContainerID);
            nextV3VolumeIndex = volumeIndex;
            return;
          } else {
            lastScannedV3ContainerIDs.remove(dbPath);
          }
        }
      } catch (IOException ex) {
        LOG.warn("Failed to scan DR block delta table {}", dbFile, ex);
      }
      if (isShuttingDown.get()) {
        return;
      }
      nextV3VolumeIndex = (volumeIndex + 1) % hddsVolumes.size();
    }
  }

  private void addCandidate(Map<Long, DeltaCandidate> candidates,
      DRBlockDeltaRecord record, RetentionStats stats, HddsVolume volume,
      File dbFile) {
    stats.scannedRecords++;
    DeltaCandidate candidate = candidates.computeIfAbsent(
        record.getContainerID(), DeltaCandidate::new);
    if (candidate.volume == null) {
      candidate.volume = volume;
      candidate.dbFile = dbFile;
    }
    candidate.recordCount++;
    if (record.getPutBlockTime() <= 0) {
      candidate.unknownAge = true;
    } else {
      candidate.newestPutBlockTime =
          Math.max(candidate.newestPutBlockTime, record.getPutBlockTime());
    }
  }

  private void cleanupCandidates(Map<Long, DeltaCandidate> candidates,
      RetentionStats stats, long nowMs) {
    for (DeltaCandidate candidate : candidates.values()) {
      if (isShuttingDown.get()) {
        return;
      }
      Container<?> container =
          containerSet.getContainer(candidate.containerID);
      if (container == null) {
        cleanupMissingV3Container(candidate, stats);
        continue;
      }
      if (!(container instanceof KeyValueContainer)) {
        stats.skippedOpenContainers++;
        continue;
      }
      KeyValueContainerData data =
          ((KeyValueContainer)container).getContainerData();
      if (!isClosedEnough(data)) {
        stats.skippedOpenContainers++;
        continue;
      }
      if (candidate.unknownAge) {
        stats.skippedUnknownAgeContainers++;
        continue;
      }
      if (nowMs - candidate.newestPutBlockTime < retentionPeriod.toMillis()) {
        stats.skippedRecentContainers++;
        continue;
      }
      stats.eligibleContainers++;
      try (DBHandle db = BlockUtils.getDB(data, conf)) {
        if (DRBlockDeltaCleaner.deleteAll(db, data)) {
          stats.deletedContainers++;
          stats.deletedRecords += candidate.recordCount;
        }
      } catch (IOException ex) {
        LOG.warn("Failed to cleanup old DR block deltas for container {}",
            candidate.containerID, ex);
      }
    }
  }

  private void cleanupMissingV3Container(DeltaCandidate candidate,
      RetentionStats stats) {
    if (candidate.volume == null || candidate.dbFile == null) {
      LOG.warn("DR block deltas for missing container {} were discovered "
              + "without V3 DB context; skip cleanup",
          candidate.containerID);
      return;
    }
    KeyValueContainerData data =
        newPlaceholderContainerData(candidate.containerID);
    data.setSchemaVersion(OzoneConsts.SCHEMA_V3);
    data.setVolume(candidate.volume);
    data.setDbFile(candidate.dbFile);
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      // Delete the marker first so a failed range deletion is retried when
      // the remaining deltas are found by the next scan.
      db.getStore().getMetadataTable().delete(data.getDRLatestEofBcsIdKey());
      db.getStore().getDRBlockDeltaTable().deleteRange(data.startKeyEmpty(),
          getContainerKeyPrefix(candidate.containerID + 1));
      stats.deletedMissingContainers++;
      stats.deletedContainers++;
      stats.deletedRecords += candidate.recordCount;
    } catch (IOException ex) {
      LOG.warn("Failed to cleanup DR block deltas for missing container {}",
          candidate.containerID, ex);
    }
  }

  /**
   * Creates a placeholder KeyValueContainerData used only to open a container
   * DB. maxSize must be positive to satisfy the ContainerData invariant; the
   * configured container size is used since the value is irrelevant to DB
   * access.
   */
  private KeyValueContainerData newPlaceholderContainerData(long containerID) {
    return new KeyValueContainerData(containerID,
        ContainerLayoutVersion.FILE_PER_BLOCK, maxContainerSize, "", "");
  }

  private boolean isClosedEnough(KeyValueContainerData data) {
    ContainerProtos.ContainerDataProto.State state = data.getState();
    return state == ContainerProtos.ContainerDataProto.State.CLOSED ||
        state == ContainerProtos.ContainerDataProto.State.QUASI_CLOSED;
  }

  @Override
  public void shutdown() {
    LOG.info("Shutting down DRBlockDeltaRetentionService");
    isShuttingDown.set(true);
    super.shutdown();
  }

  private class RetentionTask implements BackgroundTask {
    @Override
    public BackgroundTaskResult call() {
      runOnce(System.currentTimeMillis());
      return new BackgroundTaskResult.EmptyTaskResult();
    }
  }

  private static final class DeltaCandidate {
    private final long containerID;
    private HddsVolume volume;
    private File dbFile;
    private long newestPutBlockTime;
    private long recordCount;
    private boolean unknownAge;

    private DeltaCandidate(long containerID) {
      this.containerID = containerID;
    }
  }

  /**
   * Statistics of one retention scan.
   */
  public static final class RetentionStats {
    private long scannedRecords;
    private int eligibleContainers;
    private int deletedContainers;
    private long deletedRecords;
    private int deletedMissingContainers;
    private int skippedOpenContainers;
    private int skippedRecentContainers;
    private int skippedUnknownAgeContainers;

    public long getScannedRecords() {
      return scannedRecords;
    }

    public int getEligibleContainers() {
      return eligibleContainers;
    }

    public int getDeletedContainers() {
      return deletedContainers;
    }

    public long getDeletedRecords() {
      return deletedRecords;
    }

    public int getDeletedMissingContainers() {
      return deletedMissingContainers;
    }

    public int getSkippedOpenContainers() {
      return skippedOpenContainers;
    }

    public int getSkippedRecentContainers() {
      return skippedRecentContainers;
    }

    public int getSkippedUnknownAgeContainers() {
      return skippedUnknownAgeContainers;
    }
  }
}
