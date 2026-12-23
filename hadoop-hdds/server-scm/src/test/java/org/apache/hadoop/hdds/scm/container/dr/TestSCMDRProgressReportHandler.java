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

package org.apache.hadoop.hdds.scm.container.dr;

import static org.apache.hadoop.hdds.protocol.MockDatanodeDetails.randomDatanodeDetails;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getProgress;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getRpoLagMillis;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.recordAssignment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Clock;
import java.util.Collections;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerNotFoundException;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment.State;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaPendingOps;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.server.SCMDatanodeHeartbeatDispatcher.DRContainerReplicationReportFromDatanode;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.util.Time;
import org.junit.jupiter.api.Test;

class TestSCMDRProgressReportHandler {

  @Test
  void rejectsMissingManager() {
    assertThatThrownBy(() -> new SCMDRProgressReportHandler(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void updatesManagerProgressFromHeartbeatReport() {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRReplicationManager manager = newManager(config);
    SCMDRProgressReportHandler subject =
        new SCMDRProgressReportHandler(manager, () -> 2_000L);
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails target = randomDatanodeDetails();
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(99L)
        .setAssignmentEpoch(3L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(10L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(manager, assignment);
    DRContainerReplicationReportProto report =
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(99L)
            .setSource(source.getProtoBufMessage())
            .setTarget(target.getProtoBufMessage())
            .setAssignmentEpoch(3L)
            .setDurableBlockCommitSequenceId(8L)
            .setSourceBlockCommitSequenceId(10L)
            .setLatestSourcePutBlockTime(1_500L)
            .setOldestUnrecoveredPutBlockTime(1_500L)
            .setReportTime(Time.now())
            .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
            .build();

    subject.onMessage(new DRContainerReplicationReportFromDatanode(target,
        report), mock(EventPublisher.class));

    SCMDRProgressState progress = getProgress(manager, 99L);
    assertThat(progress.getDurableBlockCommitSequenceId()).isEqualTo(8L);
    assertThat(getRpoLagMillis(manager, 99L, 2_000L)).isEqualTo(500L);
  }

  @Test
  void ignoresHeartbeatReportFromUnexpectedTarget() {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRReplicationManager manager = newManager(config);
    SCMDRProgressReportHandler subject =
        new SCMDRProgressReportHandler(manager, () -> 2_000L);
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails expectedTarget = randomDatanodeDetails();
    DatanodeDetails unexpectedTarget = randomDatanodeDetails();
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(99L)
        .setAssignmentEpoch(3L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(expectedTarget)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(10L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(manager, assignment);

    subject.onMessage(new DRContainerReplicationReportFromDatanode(
        unexpectedTarget, report(99L, source, unexpectedTarget, 3L)),
        mock(EventPublisher.class));

    assertThat(getProgress(manager, 99L)).isNull();
  }

  @Test
  void ignoresHeartbeatReportWithUnexpectedAssignmentEpoch() {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRReplicationManager manager = newManager(config);
    SCMDRProgressReportHandler subject =
        new SCMDRProgressReportHandler(manager, () -> 2_000L);
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails target = randomDatanodeDetails();
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(99L)
        .setAssignmentEpoch(4L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(10L)
        .setState(State.OPEN)
        .setPreviousState(State.OPEN)
        .build();
    recordAssignment(manager, assignment);

    subject.onMessage(new DRContainerReplicationReportFromDatanode(target,
        report(99L, source, target, 3L)), mock(EventPublisher.class));

    assertThat(getProgress(manager, 99L)).isNull();
  }

  @Test
  void ignoresHeartbeatReportWithNoReportTime() {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRReplicationManager manager = newManager(config);
    SCMDRProgressReportHandler subject =
            new SCMDRProgressReportHandler(manager, () -> 2_000L);
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails target = randomDatanodeDetails();
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
            .setContainerID(99L)
            .setAssignmentEpoch(4L)
            .setSourceDns(Collections.singletonList(source))
            .setTargetDn(target)
            .setSourceDataCenter("dc1")
            .setTargetDataCenter("dc2")
            .setSourceBlockCommitSequenceId(10L)
            .setState(State.OPEN)
            .setPreviousState(State.OPEN)
            .build();
    recordAssignment(manager, assignment);

    DRContainerReplicationReportProto report =
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(99L)
            .setSource(source.getProtoBufMessage())
            .setTarget(target.getProtoBufMessage())
            .setAssignmentEpoch(3L)
            .setDurableBlockCommitSequenceId(8L)
            .setSourceBlockCommitSequenceId(10L)
            .setLatestSourcePutBlockTime(1_500L)
            .setOldestUnrecoveredPutBlockTime(1_500L)
            .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
            .build();

    subject.onMessage(new DRContainerReplicationReportFromDatanode(target, report), mock(EventPublisher.class));
    assertThat(getProgress(manager, 99L)).isNull();
  }

  @Test
  void ignoresHeartbeatReportWithNegativeLastDurableUpdateTime() {
    SCMDRReplicationConfig config = new SCMDRReplicationConfig();
    SCMDRReplicationManager manager = newManager(config);
    SCMDRProgressReportHandler subject =
            new SCMDRProgressReportHandler(manager, () -> 2_000L);
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails target = randomDatanodeDetails();
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
            .setContainerID(99L)
            .setAssignmentEpoch(4L)
            .setSourceDns(Collections.singletonList(source))
            .setTargetDn(target)
            .setSourceDataCenter("dc1")
            .setTargetDataCenter("dc2")
            .setSourceBlockCommitSequenceId(10L)
            .setState(State.OPEN)
            .setPreviousState(State.OPEN)
            .build();
    recordAssignment(manager, assignment);

    DRContainerReplicationReportProto report =
            DRContainerReplicationReportProto.newBuilder()
                    .setContainerID(99L)
                    .setSource(source.getProtoBufMessage())
                    .setTarget(target.getProtoBufMessage())
                    .setAssignmentEpoch(3L)
                    .setDurableBlockCommitSequenceId(8L)
                    .setSourceBlockCommitSequenceId(10L)
                    .setLatestSourcePutBlockTime(1_500L)
                    .setOldestUnrecoveredPutBlockTime(1_500L)
                    .setReportTime(Time.now())
                    .setLastDurableUpdateTime(-1)
                    .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
                    .build();

    subject.onMessage(new DRContainerReplicationReportFromDatanode(target, report), mock(EventPublisher.class));
    assertThat(getProgress(manager, 99L)).isNull();
  }

  private static DRContainerReplicationReportProto report(long containerID,
      DatanodeDetails source, DatanodeDetails target, long assignmentEpoch) {
    return DRContainerReplicationReportProto.newBuilder()
        .setContainerID(containerID)
        .setSource(source.getProtoBufMessage())
        .setTarget(target.getProtoBufMessage())
        .setAssignmentEpoch(assignmentEpoch)
        .setDurableBlockCommitSequenceId(8L)
        .setSourceBlockCommitSequenceId(10L)
        .setLatestSourcePutBlockTime(1_500L)
        .setOldestUnrecoveredPutBlockTime(1_500L)
        .setReportTime(Time.now())
        .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
        .build();
  }

  private static ContainerManager missingContainerManager() {
    ContainerManager containerManager = mock(ContainerManager.class);
    try {
      when(containerManager.getContainer(any(ContainerID.class)))
          .thenThrow(new ContainerNotFoundException("missing"));
    } catch (ContainerNotFoundException e) {
      throw new AssertionError(e);
    }
    return containerManager;
  }

  private static SCMDRReplicationManager newManager(
      SCMDRReplicationConfig config) {
    SCMDRPlacementPolicy placementPolicy = mock(SCMDRPlacementPolicy.class);
    when(placementPolicy.supportDR()).thenReturn(true);
    try {
      SCMDRReplicationManager manager = new SCMDRReplicationManager(config,
          placementPolicy, (target, command) -> { }, mock(SCMDRMetrics.class),
          SCMDRStateManagerTestUtil.newInMemoryStateManager(), () -> 1L,
          SCMContext.emptyContext(), Clock.systemUTC(), mock(NodeManager.class),
          missingContainerManager(), new ContainerReplicaPendingOps(Clock.systemUTC(), null), 1024L);
      manager.setDrEnabled(true);
      manager.notifyStatusChanged();
      return manager;
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }
}
