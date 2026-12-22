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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.MoreExecutors;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.ozoneimpl.ContainerController;
import org.apache.hadoop.ozone.container.ozoneimpl.OzoneContainer;
import org.apache.hadoop.ozone.protocol.commands.DRValidateTargetContainerCommand;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

class TestDRValidateTargetContainerCommandHandler {

  @Test
  void matchingChecksumsForOpenTargetAreReported() {
    byte[] checksum = {1, 2, 3};
    TestContext test = context(checksum, checksum);

    test.handler.handle(test.command, test.ozoneContainer, test.stateContext,
        null);

    ArgumentCaptor<DRContainerReplicationReportProto> report =
        ArgumentCaptor.forClass(DRContainerReplicationReportProto.class);
    verify(test.stateContext).addIncrementalDRContainerReplicationReport(
        report.capture());
    assertThat(report.getValue().getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.CHECKSUM_VALIDATED);
    assertThat(report.getValue().getAssignmentEpoch()).isEqualTo(7L);
    assertThat(report.getValue().getDurableBlockCommitSequenceId())
        .isEqualTo(12L);
    assertThat(report.getValue().getSourceBlockCommitSequenceId())
        .isEqualTo(12L);
    assertThat(test.registry.beginPromotion(1L, 7L)).isNotNull();
  }

  @Test
  void validationUsesBcsidDerivedByTargetChecksum() {
    TestContext test = context(new byte[]{1}, new byte[]{1});
    AtomicLong sourceValidationBcsId = new AtomicLong();
    AtomicLong targetValidationBcsId = new AtomicLong();
    DRValidateTargetContainerCommandHandler handler =
        new DRValidateTargetContainerCommandHandler(test.registry,
            Duration.ofSeconds(1),
            (ignored, validationBcsId) -> {
              sourceValidationBcsId.set(validationBcsId);
              return new DRContainerChecksumInfo(1L, validationBcsId, 12L,
                  1, new byte[]{1});
            },
            (ignored, finalBcsId, checksumVersion) -> {
              targetValidationBcsId.set(11L);
              return new DRContainerChecksumInfo(1L, 11L,
                  finalBcsId, checksumVersion, new byte[]{1});
            }, MoreExecutors.newDirectExecutorService(), 1);

    handler.handle(test.command, test.ozoneContainer, test.stateContext, null);

    assertThat(sourceValidationBcsId).hasValue(11L);
    assertThat(targetValidationBcsId).hasValue(11L);
    verify(test.stateContext).addIncrementalDRContainerReplicationReport(
        org.mockito.ArgumentMatchers.argThat(report ->
            report.getDurableBlockCommitSequenceId() == 12L));
  }

  @Test
  void mismatchIsReportedAfterSingleScan() {
    AtomicInteger scans = new AtomicInteger();
    TestContext test = context(new byte[]{1}, new byte[]{2}, scans);

    test.handler.handle(test.command, test.ozoneContainer, test.stateContext,
        null);

    assertThat(scans).hasValue(1);
    verify(test.stateContext).addIncrementalDRContainerReplicationReport(
        org.mockito.ArgumentMatchers.argThat(report ->
            report.getStatus() ==
                DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH));
    assertThat(test.registry.beginPromotion(1L, 7L)).isNotNull();
  }

  @Test
  void semanticChecksumRejectionIsReportedAsMismatch() {
    TestContext test = context(new byte[]{1}, new byte[]{1});
    DRValidateTargetContainerCommandHandler handler =
        new DRValidateTargetContainerCommandHandler(test.registry,
            Duration.ofSeconds(1),
            (ignored, validationBcsId) -> {
              throw new DRContainerChecksumMismatchException(
                  "missing EOF delta history");
            },
            (ignored, finalBcsId, checksumVersion) ->
                new DRContainerChecksumInfo(1L, 10L, finalBcsId,
                    checksumVersion, new byte[]{1}),
            MoreExecutors.newDirectExecutorService(), 1);

    handler.handle(test.command, test.ozoneContainer, test.stateContext, null);

    verify(test.stateContext).addIncrementalDRContainerReplicationReport(
        org.mockito.ArgumentMatchers.argThat(report ->
            report.getStatus() ==
                DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH &&
            report.getDurableBlockCommitSequenceId() == 12L &&
            report.getSourceBlockCommitSequenceId() == 12L));
  }

  @Test
  void checksumMetadataRejectionLogsCommandSourceAndTargetValues() {
    TestContext test = context(new byte[]{1}, new byte[]{1});
    DRValidateTargetContainerCommandHandler handler =
        new DRValidateTargetContainerCommandHandler(test.registry,
            Duration.ofSeconds(1),
            (ignored, validationBcsId) ->
                new DRContainerChecksumInfo(2L, 9L, 13L, 2,
                    new byte[]{1}),
            (ignored, finalBcsId, checksumVersion) ->
                new DRContainerChecksumInfo(1L, 10L, finalBcsId,
                    checksumVersion, new byte[]{1}),
            MoreExecutors.newDirectExecutorService(), 1);
    GenericTestUtils.LogCapturer logs = GenericTestUtils.LogCapturer
        .captureLogs(LoggerFactory.getLogger(
            DRValidateTargetContainerCommandHandler.class));

    handler.handle(test.command, test.ozoneContainer, test.stateContext, null);

    assertThat(logs.getOutput())
        .contains("command(container=1, validation BCSID=10, final BCSID=12)")
        .contains("source(container=2, validation BCSID=9, final BCSID=13, " +
            "version=2)")
        .contains("target(container=1, validation BCSID=10, final BCSID=12, " +
            "version=1)");
  }

  @Test
  void targetChecksumUsesCurrentVersion() {
    AtomicInteger requestedVersion = new AtomicInteger();
    TestContext test = context(new byte[]{1}, new byte[]{1},
        new AtomicInteger(), DRContainerChecksumVersion.CURRENT_VERSION,
        requestedVersion);

    test.handler.handle(test.command, test.ozoneContainer, test.stateContext,
        null);

    assertThat(requestedVersion)
        .hasValue(DRContainerChecksumVersion.CURRENT_VERSION);
  }

  @Test
  void sameAssignmentWithWrongFinalBcsidReportsMismatch() {
    AtomicInteger sourceChecksumRequests = new AtomicInteger();
    TestContext test = context(new byte[]{1}, new byte[]{1},
        new AtomicInteger(), 1, new AtomicInteger(),
        sourceChecksumRequests);
    when(test.containerData.getBlockCommitSequenceId()).thenReturn(11L);

    test.handler.handle(test.command, test.ozoneContainer, test.stateContext,
        null);

    assertThat(sourceChecksumRequests).hasValue(0);
    verify(test.stateContext).addIncrementalDRContainerReplicationReport(
        org.mockito.ArgumentMatchers.argThat(report ->
            report.getStatus() ==
                DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH));
  }

  @Test
  void staleAssignmentIsIgnored() {
    AtomicInteger sourceChecksumRequests = new AtomicInteger();
    TestContext test = context(new byte[]{1}, new byte[]{1},
        new AtomicInteger(), 1, new AtomicInteger(),
        sourceChecksumRequests);
    when(test.containerData.getDrAssignmentEpoch()).thenReturn(8L);

    test.handler.handle(test.command, test.ozoneContainer, test.stateContext,
        null);

    assertThat(sourceChecksumRequests).hasValue(0);
    verify(test.stateContext, org.mockito.Mockito.never())
        .addIncrementalDRContainerReplicationReport(
            org.mockito.ArgumentMatchers.any());
  }

  @Test
  void commandRoundTripsThroughProto() {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    DRValidateTargetContainerCommand command =
        new DRValidateTargetContainerCommand(
            1L, 7L, 12L, source, target);

    DRValidateTargetContainerCommand roundTrip =
        DRValidateTargetContainerCommand.getFromProtobuf(command.getProto());

    assertThat(roundTrip.getContainerID()).isEqualTo(1L);
    assertThat(roundTrip.getAssignmentEpoch()).isEqualTo(7L);
    assertThat(roundTrip.getFinalBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(roundTrip.getSource()).isEqualTo(source);
    assertThat(roundTrip.getTarget()).isEqualTo(target);
  }

  private static TestContext context(byte[] sourceChecksum,
      byte[] targetChecksum) {
    return context(sourceChecksum, targetChecksum, new AtomicInteger());
  }

  private static TestContext context(byte[] sourceChecksum,
      byte[] targetChecksum, AtomicInteger scans) {
    return context(sourceChecksum, targetChecksum, scans, 1,
        new AtomicInteger());
  }

  private static TestContext context(byte[] sourceChecksum,
      byte[] targetChecksum, AtomicInteger scans, int checksumVersion,
      AtomicInteger requestedVersion) {
    return context(sourceChecksum, targetChecksum, scans, checksumVersion,
        requestedVersion, new AtomicInteger());
  }

  private static TestContext context(byte[] sourceChecksum,
      byte[] targetChecksum, AtomicInteger scans, int checksumVersion,
      AtomicInteger requestedVersion, AtomicInteger sourceChecksumRequests) {
    ContainerDRTargetTaskRegistry registry =
        new ContainerDRTargetTaskRegistry();
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    DRValidateTargetContainerCommand command =
        new DRValidateTargetContainerCommand(
            1L, 7L, 12L, source, target);
    OzoneContainer ozoneContainer = mock(OzoneContainer.class);
    ContainerController controller = mock(ContainerController.class);
    KeyValueContainer container = mock(KeyValueContainer.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    StateContext stateContext = mock(StateContext.class);
    when(ozoneContainer.getController()).thenReturn(controller);
    when(controller.getContainer(1L)).thenReturn(container);
    when(container.getContainerData()).thenReturn(data);
    when(data.isDrReplica()).thenReturn(true);
    when(data.getDrAssignmentEpoch()).thenReturn(7L);
    when(data.getState()).thenReturn(
        ContainerProtos.ContainerDataProto.State.OPEN);
    when(data.getBlockCommitSequenceId()).thenReturn(12L);
    DRValidateTargetContainerCommandHandler handler =
        new DRValidateTargetContainerCommandHandler(registry,
            Duration.ofSeconds(1),
            (ignored, validationBcsId) -> {
              sourceChecksumRequests.incrementAndGet();
              return new DRContainerChecksumInfo(1L, validationBcsId, 12L,
                  checksumVersion, sourceChecksum);
            },
            (ignored, finalBcsId,
                requestedChecksumVersion) -> {
              scans.incrementAndGet();
              requestedVersion.set(requestedChecksumVersion);
              return new DRContainerChecksumInfo(1L, 10L,
                  finalBcsId, requestedChecksumVersion,
                  targetChecksum);
            },
            MoreExecutors.newDirectExecutorService(), 1);
    return new TestContext(registry, command, ozoneContainer, stateContext,
        data, handler);
  }

  private static final class TestContext {
    private final ContainerDRTargetTaskRegistry registry;
    private final DRValidateTargetContainerCommand command;
    private final OzoneContainer ozoneContainer;
    private final StateContext stateContext;
    private final KeyValueContainerData containerData;
    private final DRValidateTargetContainerCommandHandler handler;

    private TestContext(ContainerDRTargetTaskRegistry registry,
        DRValidateTargetContainerCommand command, OzoneContainer ozoneContainer,
        StateContext stateContext, KeyValueContainerData containerData,
        DRValidateTargetContainerCommandHandler handler) {
      this.registry = registry;
      this.command = command;
      this.ozoneContainer = ozoneContainer;
      this.stateContext = stateContext;
      this.containerData = containerData;
      this.handler = handler;
    }
  }
}
