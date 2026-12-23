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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.ozone.common.statemachine.InvalidStateTransitionException;
import org.junit.jupiter.api.Test;

/**
 * Tests persisted DR assignment lifecycle state.
 */
class TestSCMDRReplicationAssignment {

  @Test
  void identifiesCommonLifecycleStateSets() {
    assertStateSet(
        SCMDRReplicationAssignment.States.OPEN_OR_CLOSED_CATCHING_UP,
        SCMDRReplicationAssignment.State.OPEN,
        SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertStateSet(
        SCMDRReplicationAssignment.States.CLOSED_CATCHING_UP_OR_PROMOTING,
        SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP,
        SCMDRReplicationAssignment.State.PROMOTING);
    assertStateSet(
        SCMDRReplicationAssignment.States
            .PROMOTING_OR_FALLBACK_COPY_PENDING,
        SCMDRReplicationAssignment.State.PROMOTING,
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertStateSet(
        SCMDRReplicationAssignment.States
            .FALLBACK_COPY_PENDING_OR_PROMOTED,
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING,
        SCMDRReplicationAssignment.State.PROMOTED);

    assertThat(EnumSet.allOf(SCMDRReplicationAssignment.State.class))
        .allSatisfy(state -> {
          assertThat(state.isOpenOrClosedCatchingUp())
              .isEqualTo(SCMDRReplicationAssignment.States
                  .OPEN_OR_CLOSED_CATCHING_UP.contains(state));
          assertThat(state.isClosedCatchingUpOrPromoting())
              .isEqualTo(SCMDRReplicationAssignment.States
                  .CLOSED_CATCHING_UP_OR_PROMOTING.contains(state));
          assertThat(state.isPromotingOrFallbackCopyPending())
              .isEqualTo(SCMDRReplicationAssignment.States
                  .PROMOTING_OR_FALLBACK_COPY_PENDING.contains(state));
          assertThat(state.isFallbackCopyPendingOrPromoted())
              .isEqualTo(SCMDRReplicationAssignment.States
                  .FALLBACK_COPY_PENDING_OR_PROMOTED.contains(state));
        });
  }

  @Test
  void toBuilderPreservesAllFields() {
    SCMDRReplicationAssignment assignment = assignment(
        SCMDRReplicationAssignment.State.OPEN, 100L).toBuilder()
        .setReassignmentCount(3)
        .build();

    SCMDRReplicationAssignment copy = assignment.toBuilder().build();

    assertThat(copy).isEqualTo(assignment);
    assertThat(copy.getReassignmentCount()).isEqualTo(3);
  }

  @Test
  void transitionUpdatesStateTimingAndPreviousState() throws Exception {
    SCMDRReplicationAssignment open = assignment(
        SCMDRReplicationAssignment.State.OPEN, 100L);

    SCMDRReplicationAssignment closed = open.applyEvent(
        SCMDRReplicationAssignment.Event.SOURCE_CLOSED, 200L)
        .build();
    assertThat(closed.getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(closed.getPreviousState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(closed.getStateEnterTime()).isEqualTo(200L);
    assertThat(closed.getPreviousStateEnterTime()).isEqualTo(100L);
    assertThat(closed.getCreatedTime()).isEqualTo(100L);
    assertThat(closed.getUpdatedTime()).isEqualTo(200L);
  }

  @Test
  void rejectsInvalidLifecycleTransition() {
    SCMDRReplicationAssignment open = assignment(
        SCMDRReplicationAssignment.State.OPEN, 100L);

    assertThatThrownBy(() -> open.applyEvent(
        SCMDRReplicationAssignment.Event.TARGET_REPLICA_PROMOTED, 200L).build())
        .isInstanceOf(InvalidStateTransitionException.class);
  }

  @Test
  void mapsStateForReassignmentAcrossEpochs() throws Exception {
    assertThat(assignment(SCMDRReplicationAssignment.State.OPEN, 100L)
        .getReassignmentState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(assignment(
        SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP, 100L)
        .getReassignmentState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(assignment(SCMDRReplicationAssignment.State.PROMOTING, 100L)
        .getReassignmentState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(assignment(
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING, 100L)
        .getReassignmentState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
  }

  @Test
  void rejectsReassignmentFromPromotedState() {
    SCMDRReplicationAssignment promoted = assignment(
        SCMDRReplicationAssignment.State.PROMOTED, 100L);

    assertThatThrownBy(promoted::getReassignmentState)
        .isInstanceOf(InvalidStateTransitionException.class);
  }

  @Test
  void duplicateStateNoOpKeepsTimingStable() {
    SCMDRReplicationAssignment promoted = assignment(
        SCMDRReplicationAssignment.State.PROMOTED, 100L);

    SCMDRReplicationAssignment unchanged =
        promoted.withState(SCMDRReplicationAssignment.State.PROMOTED, 200L);

    assertThat(unchanged).isSameAs(promoted);
    assertThat(unchanged.getStateEnterTime()).isEqualTo(100L);
    assertThat(unchanged.getUpdatedTime()).isEqualTo(100L);
  }

  private static void assertStateSet(
      Set<SCMDRReplicationAssignment.State> actual,
      SCMDRReplicationAssignment.State... expected) {
    assertThat(actual).containsExactlyInAnyOrder(expected);
  }

  private static SCMDRReplicationAssignment assignment(
      SCMDRReplicationAssignment.State state, long now) {
    DatanodeDetails source =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack1");
    DatanodeDetails target =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(2L)
        .setSourceDns(Collections.singletonList(source))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(7L)
        .setState(state)
        .setCreatedTime(now)
        .setStateEnterTime(now)
        .setPreviousState(state)
        .setPreviousStateEnterTime(now)
        .setUpdatedTime(now)
        .build();
  }
}
