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

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.apache.hadoop.ozone.container.common.impl.ContainerImplTestUtils.newContainerSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.common.impl.ContainerSet;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.common.utils.ContainerLogger;
import org.apache.hadoop.ozone.container.common.utils.StorageVolumeUtil;
import org.apache.hadoop.ozone.container.common.volume.HddsVolume;
import org.apache.hadoop.ozone.container.common.volume.MutableVolumeSet;
import org.apache.hadoop.ozone.container.common.volume.RoundRobinVolumeChoosingPolicy;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupSourceDeltasCommand;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests source-side DR delta cleanup command handling.
 */
class TestDRCleanupSourceDeltasCommandHandler {
  @TempDir
  private Path tempDir;

  @Test
  void deletesSourceDeltaRecordsForV3Container() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    assertTrue(data.hasSchema(OzoneConsts.SCHEMA_V3),
        "default container should be schema V3 in test env");
    data.setState(ContainerProtos.ContainerDataProto.State.CLOSED);
    data.updateBlockCommitSequenceId(3L);

    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      try (BatchOperation batch =
               db.getStore().getBatchHandler().initBatchOperation()) {
        db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
            data.getDRBlockDeltaKey(2L, 10L),
            deltaRecord(1L, 2L, 10L, 5L, 1000L));
        db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
            data.getDRBlockDeltaKey(3L, 11L),
            deltaRecord(1L, 3L, 11L, 6L, 2000L));
        db.getStore().getBatchHandler().commitBatchOperation(batch);
      }
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
    }

    Configurator.setLevel(ContainerLogger.LOG_NAME, Level.INFO);
    GenericTestUtils.LogCapturer logCapturer =
        GenericTestUtils.LogCapturer.log4j2(ContainerLogger.LOG_NAME);
    logCapturer.clearOutput();

    subject().handle(
        new DRCleanupSourceDeltasCommand(1L, 1L, 3L),
        ozoneContainer(container), null, null);

    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
      assertThat(db.getStore().getMetadataTable()
          .get(data.getDRLatestEofBcsIdKey())).isEqualTo(3L);
    }
    assertTrue(logCapturer.getOutput()
        .contains("Event=DR_SOURCE_DELTAS_CLEANED"));
  }

  @Test
  void retainsSourceDeltaRecordsForOpenContainer() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    data.updateBlockCommitSequenceId(3L);
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      db.getStore().getDRBlockDeltaTable().put(
          data.getDRBlockDeltaKey(3L, 11L),
          deltaRecord(1L, 3L, 11L, 6L, 2000L));
    }

    subject().handle(
        new DRCleanupSourceDeltasCommand(1L, 1L, 3L),
        ozoneContainer(container), null, null);

    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
    }
  }

  @Test
  void skipsCleanupWhenContainerBcsidDiffersFromSourceFinalBcsid()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    KeyValueContainer container = createContainer(conf, 1L);
    KeyValueContainerData data = container.getContainerData();
    assertTrue(data.hasSchema(OzoneConsts.SCHEMA_V3),
        "default container should be schema V3 in test env");

    // The container BCSID does not match the command's sourceFinalBcsid.
    // Cleanup should be skipped entirely.
    data.setState(ContainerProtos.ContainerDataProto.State.CLOSED);
    data.updateBlockCommitSequenceId(5L);

    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      try (BatchOperation batch =
               db.getStore().getBatchHandler().initBatchOperation()) {
        db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
            data.getDRBlockDeltaKey(2L, 10L),
            deltaRecord(1L, 2L, 10L, 5L, 1000L));
        db.getStore().getDRBlockDeltaTable().putWithBatch(batch,
            data.getDRBlockDeltaKey(3L, 11L),
            deltaRecord(1L, 3L, 11L, 6L, 2000L));
        db.getStore().getBatchHandler().commitBatchOperation(batch);
      }
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
    }

    subject().handle(
        new DRCleanupSourceDeltasCommand(1L, 1L, 3L),
        ozoneContainer(container), null, null);

    // Records should NOT be deleted when container BCSID (5)
    // does not match sourceFinalBcsid (3).
    try (DBHandle db = BlockUtils.getDB(data, conf)) {
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(2L, 10L)));
      assertNotNull(db.getStore().getDRBlockDeltaTable()
          .get(data.getDRBlockDeltaKey(3L, 11L)));
    }
  }

  @Test
  void cleanupCommandRoundTripsAssignmentEpoch() {
    DRCleanupSourceDeltasCommand command =
        new DRCleanupSourceDeltasCommand(1L, 9L, 3L);

    DRCleanupSourceDeltasCommand decoded =
        DRCleanupSourceDeltasCommand.getFromProtobuf(command.getProto());

    org.junit.jupiter.api.Assertions.assertEquals(1L, decoded.getContainerID());
    org.junit.jupiter.api.Assertions.assertEquals(9L,
        decoded.getAssignmentEpoch());
    org.junit.jupiter.api.Assertions.assertEquals(3L,
        decoded.getSourceFinalBlockCommitSequenceId());
  }

  @Test
  void queuesOneCleanupForDuplicateContainerAndEpoch() throws Exception {
    QueuedExecutorService executor = new QueuedExecutorService();
    DRCleanupSourceDeltasCommandHandler subject =
        new DRCleanupSourceDeltasCommandHandler(executor, 1);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerSet containerSet = mock(ContainerSet.class);
    when(ozoneContainer.getContainerSet()).thenReturn(containerSet);
    DRCleanupSourceDeltasCommand command =
        new DRCleanupSourceDeltasCommand(1L, 7L, 3L);

    subject.handle(command, ozoneContainer, null, null);
    subject.handle(command, ozoneContainer, null, null);

    assertThat(executor.commandCount()).isOne();
    assertThat(subject.getQueuedCount()).isOne();
    assertThat(subject.getInvocationCount()).isZero();
    executor.runNext();
    assertThat(subject.getQueuedCount()).isZero();
    assertThat(subject.getInvocationCount()).isOne();
  }

  @Test
  void doesNotDeduplicateDifferentAssignmentEpochs() {
    QueuedExecutorService executor = new QueuedExecutorService();
    DRCleanupSourceDeltasCommandHandler subject =
        new DRCleanupSourceDeltasCommandHandler(executor, 2);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);

    subject.handle(new DRCleanupSourceDeltasCommand(1L, 7L, 3L),
        ozoneContainer, null, null);
    subject.handle(new DRCleanupSourceDeltasCommand(1L, 8L, 3L),
        ozoneContainer, null, null);

    assertThat(executor.commandCount()).isEqualTo(2);
    assertThat(subject.getQueuedCount()).isEqualTo(2);
  }

  @Test
  void skipsCleanupWhenContainerMappingChangesBeforeLockValidation()
      throws Exception {
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainer replacement = mock(KeyValueContainer.class);
    ContainerSet containerSet = mock(ContainerSet.class);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    when(ozoneContainer.getContainerSet()).thenReturn(containerSet);
    doReturn(container).doReturn(replacement).when(containerSet)
        .getContainer(1L);

    subject().handle(new DRCleanupSourceDeltasCommand(1L, 7L, 3L),
        ozoneContainer, null, null);

    verify(container).writeLockInterruptibly();
    verify(container).writeUnlock();
    verify(container, never()).getContainerData();
  }

  @Test
  void rejectedCommandCanBeRetried() {
    RejectOnceExecutorService executor = new RejectOnceExecutorService();
    DRCleanupSourceDeltasCommandHandler subject =
        new DRCleanupSourceDeltasCommandHandler(executor, 1);
    DRCleanupSourceDeltasCommand command =
        new DRCleanupSourceDeltasCommand(1L, 7L, 3L);

    subject.handle(command, mock(OzoneContainer.class), null, null);
    subject.handle(command, mock(OzoneContainer.class), null, null);

    assertThat(executor.commandCount()).isOne();
    assertThat(subject.getQueuedCount()).isOne();
  }

  private static DRCleanupSourceDeltasCommandHandler subject() {
    return new DRCleanupSourceDeltasCommandHandler(
        newDirectExecutorService(), 1);
  }

  private OzoneContainer ozoneContainer(KeyValueContainer container)
      throws Exception {
    ContainerSet containerSet = newContainerSet(10);
    containerSet.addContainer(container);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    when(ozoneContainer.getContainerSet()).thenReturn(containerSet);
    return ozoneContainer;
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

  private KeyValueContainer createContainer(OzoneConfiguration conf,
      long containerID) throws IOException {
    HddsVolume volume = new HddsVolume.Builder(
        Files.createDirectory(tempDir.resolve("volume")).toString())
        .conf(conf)
        .build();
    MutableVolumeSet volumeSet = mock(MutableVolumeSet.class);
    when(volumeSet.getVolumesList()).thenReturn(java.util.Collections
        .singletonList(volume));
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

  private static class QueuedExecutorService
      extends AbstractExecutorService {
    private final List<Runnable> commands = new ArrayList<>();
    private boolean shutdown;

    void runNext() {
      commands.remove(0).run();
    }

    int commandCount() {
      return commands.size();
    }

    @Override
    public void shutdown() {
      shutdown = true;
    }

    @Override
    public List<Runnable> shutdownNow() {
      shutdown = true;
      return new ArrayList<>(commands);
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return shutdown;
    }

    @Override
    public void execute(Runnable command) {
      commands.add(command);
    }
  }

  private static final class RejectOnceExecutorService
      extends QueuedExecutorService {
    private boolean reject = true;

    @Override
    public void execute(Runnable command) {
      if (reject) {
        reject = false;
        throw new RejectedExecutionException("test");
      }
      super.execute(command);
    }
  }
}
