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
import static org.mockito.Mockito.when;

import com.google.protobuf.Message;
import java.lang.reflect.Method;
import java.util.List;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMHeartbeatRequestProto;
import org.apache.hadoop.hdds.scm.net.HostAndPort;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeStateMachine;
import org.apache.hadoop.ozone.container.common.statemachine.EndpointStateMachine;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.container.common.states.endpoint.HeartbeatEndpointTask;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.junit.jupiter.api.Test;

/**
 * Tests publishing DR progress through StateContext incremental reports.
 */
class TestStateContextContainerDRProgressReporter {
  private static final HostAndPort SCM = new HostAndPort("scm", 9860);

  @Test
  void addsIncrementalHeartbeatReport() {
    StateContext context = new StateContext(new OzoneConfiguration(),
        DatanodeStateMachine.DatanodeStates.RUNNING,
        mock(DatanodeStateMachine.class), "");
    context.addEndpoint(SCM);
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);

    subject.report(command(1L, 2L), 7L, 9L, 123L, 111L,
        ContainerDRTargetTask.State.STREAMING, "ok");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getContainerID()).isEqualTo(1L);
    assertThat(report.getAssignmentEpoch()).isEqualTo(2L);
    assertThat(report.getDurableBlockCommitSequenceId()).isEqualTo(7L);
    assertThat(report.getSourceBlockCommitSequenceId()).isEqualTo(9L);
    assertThat(report.getLatestSourcePutBlockTime()).isEqualTo(123L);
    assertThat(report.getOldestUnrecoveredPutBlockTime()).isEqualTo(111L);
    assertThat(report.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.STREAMING);
  }

  @Test
  void mapsFallbackRequiredToTypedReportStatus() {
    StateContext context = new StateContext(new OzoneConfiguration(),
        DatanodeStateMachine.DatanodeStates.RUNNING,
        mock(DatanodeStateMachine.class), "");
    context.addEndpoint(SCM);
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);

    subject.report(command(1L, 2L), 0L, 9L, 0L, 0L,
        ContainerDRTargetTask.State.FALLBACK_REQUIRED,
        "DELTA_GAP");

    List<Message> reports = context.getAllAvailableReports(SCM);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED);
    assertThat(report.getFailureCode())
        .isEqualTo("DELTA_GAP");
  }

  @Test
  void coalescesRoutineReportsByHighestDurableBCSID() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);

    subject.report(command, 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "old");
    subject.report(command, 8L, 9L, 101L, 101L,
        ContainerDRTargetTask.State.STREAMING, "new");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getDurableBlockCommitSequenceId()).isEqualTo(8L);
    assertThat(report.getMessage()).isEqualTo("new");
  }

  @Test
  void coalescesRoutineReportsBySourceBCSIDWhenDurableBCSIDIsEqual() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);

    subject.report(command, 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "old-source");
    subject.report(command, 7L, 10L, 101L, 101L,
        ContainerDRTargetTask.State.NO_NEW_DELTAS, "new-source");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getSourceBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(report.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.NO_NEW_DELTAS);
    assertThat(report.getMessage()).isEqualTo("new-source");
  }

  @Test
  void keepsHigherDurableBCSIDWhenNewRoutineReportRegresses() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);

    subject.report(command, 8L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "higher-durable");
    subject.report(command, 7L, 10L, 101L, 101L,
        ContainerDRTargetTask.State.STREAMING, "lower-durable");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getDurableBlockCommitSequenceId()).isEqualTo(8L);
    assertThat(report.getMessage()).isEqualTo("higher-durable");
  }

  @Test
  void lifecycleReportReplacesRoutineProgressAndIsNotReplacedByRoutine() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);

    subject.report(command, 8L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "routine");
    subject.report(command, 0L, 9L, 101L, 101L,
        ContainerDRTargetTask.State.FALLBACK_REQUIRED,
        "DELTA_GAP");
    subject.report(command, 9L, 10L, 102L, 102L,
        ContainerDRTargetTask.State.STREAMING, "later-routine");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED);
    assertThat(report.getFailureCode())
        .isEqualTo("DELTA_GAP");
  }

  @Test
  void caughtUpClosedReportReplacesRoutineProgressAndIsNotReplacedByRoutine() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);

    subject.report(command, 8L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "routine");
    subject.report(command, 9L, 9L, 101L, 101L,
        ContainerDRTargetTask.State.CAUGHT_UP_CLOSED, "closed");
    subject.report(command, 10L, 10L, 102L, 102L,
        ContainerDRTargetTask.State.STREAMING, "later-routine");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED);
    assertThat(report.getMessage()).isEqualTo("closed");
  }

  @Test
  void caughtUpClosedBelowSourceDoesNotReplaceRoutineProgress() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);

    subject.report(command, 10L, 12L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "streaming");
    subject.report(command, 10L, 12L, 101L, 101L,
        ContainerDRTargetTask.State.CAUGHT_UP_CLOSED, "closed");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).singleElement().satisfies(message -> {
      DRContainerReplicationReportProto report =
          (DRContainerReplicationReportProto) message;
      assertThat(report.getStatus())
          .isEqualTo(DRContainerReplicationReportProto.Status.STREAMING);
      assertThat(report.getMessage()).isEqualTo("streaming");
    });
  }

  @Test
  void keepsDifferentContainersEpochsAndTargetsSeparate() {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);

    subject.report(command(1L, 2L), 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "container-1");
    subject.report(command(2L, 2L), 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "container-2");
    subject.report(command(1L, 3L), 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "epoch-3");
    subject.report(command(1L, 2L), 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "target-2");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(4);
  }

  @Test
  void putBackDRProgressReportCoalescesWithNewProgress() throws Exception {
    StateContext context = stateContext();
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);
    subject.report(command, 7L, 9L, 100L, 100L,
        ContainerDRTargetTask.State.STREAMING, "pending");
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)context.getAllAvailableReports(SCM)
            .get(0);
    SCMHeartbeatRequestProto.Builder requestBuilder =
        SCMHeartbeatRequestProto.newBuilder()
            .addDrContainerReplicationReports(report);
    EndpointStateMachine endpoint = mock(EndpointStateMachine.class);
    when(endpoint.getAddress()).thenReturn(SCM);
    HeartbeatEndpointTask heartbeat = new HeartbeatEndpointTask(endpoint,
        new OzoneConfiguration(), context);
    Method putBackIncrementalReports =
        HeartbeatEndpointTask.class.getDeclaredMethod(
            "putBackIncrementalReports", SCMHeartbeatRequestProto.Builder.class);
    putBackIncrementalReports.setAccessible(true);

    putBackIncrementalReports.invoke(heartbeat, requestBuilder);
    subject.report(command, 8L, 10L, 101L, 101L,
        ContainerDRTargetTask.State.STREAMING, "newer");

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).hasSize(1);
    DRContainerReplicationReportProto coalesced =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(coalesced.getDurableBlockCommitSequenceId()).isEqualTo(8L);
    assertThat(coalesced.getSourceBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(coalesced.getMessage()).isEqualTo("newer");
  }

  @Test
  void validatedClosedReplacesPendingCaughtUpClosed() {
    StateContext context = stateContext();
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);
    context.addIncrementalDRContainerReplicationReport(report(command,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED, 100L));
    context.addIncrementalDRContainerReplicationReport(report(command,
        DRContainerReplicationReportProto.Status.CHECKSUM_VALIDATED, 101L));

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).singleElement().satisfies(message ->
        assertThat(((DRContainerReplicationReportProto)message).getStatus())
            .isEqualTo(DRContainerReplicationReportProto.Status
                .CHECKSUM_VALIDATED));
  }

  @Test
  void checksumMismatchReplacesPendingCaughtUpClosed() {
    StateContext context = stateContext();
    DRStartTargetContainerReplicationCommand command = command(1L, 2L);
    context.addIncrementalDRContainerReplicationReport(report(command,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED, 100L));
    context.addIncrementalDRContainerReplicationReport(report(command,
        DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH, 101L));

    List<Message> reports = context.getAllAvailableReports(SCM);
    assertThat(reports).singleElement().satisfies(message ->
        assertThat(((DRContainerReplicationReportProto)message).getStatus())
            .isEqualTo(DRContainerReplicationReportProto.Status
                .CHECKSUM_MISMATCH));
  }

  private static StateContext stateContext() {
    StateContext context = new StateContext(new OzoneConfiguration(),
        DatanodeStateMachine.DatanodeStates.RUNNING,
        mock(DatanodeStateMachine.class), "");
    context.addEndpoint(SCM);
    return context;
  }

  @Test
  void mapsReassignmentRequiredToTypedReportStatus() {
    StateContext context = new StateContext(new OzoneConfiguration(),
        DatanodeStateMachine.DatanodeStates.RUNNING,
        mock(DatanodeStateMachine.class), "");
    context.addEndpoint(SCM);
    StateContextContainerDRProgressReporter subject =
        new StateContextContainerDRProgressReporter(context);

    subject.report(command(1L, 2L), 0L, 9L, 0L, 0L,
        ContainerDRTargetTask.State.REASSIGNMENT_REQUIRED,
        "TARGET_CONTAINER_EXISTS");

    List<Message> reports = context.getAllAvailableReports(SCM);
    DRContainerReplicationReportProto report =
        (DRContainerReplicationReportProto)reports.get(0);
    assertThat(report.getStatus())
        .isEqualTo(DRContainerReplicationReportProto.Status
            .REASSIGNMENT_REQUIRED);
    assertThat(report.getFailureCode()).isEqualTo("TARGET_CONTAINER_EXISTS");
  }

  private static DRStartTargetContainerReplicationCommand command(long containerID,
      long epoch) {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID, source, target, epoch);
  }

  private static DRContainerReplicationReportProto report(
      DRStartTargetContainerReplicationCommand command,
      DRContainerReplicationReportProto.Status status, long reportTime) {
    return DRContainerReplicationReportProto.newBuilder()
        .setContainerID(command.getContainerID())
        .setSource(command.getSource().getProtoBufMessage())
        .setTarget(command.getTarget().getProtoBufMessage())
        .setAssignmentEpoch(command.getAssignmentEpoch())
        .setDurableBlockCommitSequenceId(7L)
        .setSourceBlockCommitSequenceId(7L)
        .setReportTime(reportTime)
        .setStatus(status)
        .build();
  }
}
