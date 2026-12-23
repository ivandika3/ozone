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

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto2Codec;
import org.apache.hadoop.ozone.common.statemachine.InvalidStateTransitionException;
import org.apache.hadoop.ozone.common.statemachine.StateMachine;

/**
 * SCM assignment state for an open-container DR target-pull stream.
 *
 * <p>The assignment epoch is a fencing token for SCM assignment. SCM
 * increments it only when it supersedes the current assignment, for example
 * when the OPEN container's DR target moves to another host datanode. Reissuing
 * the same persisted assignment after SCM restart or leadership change keeps
 * the same epoch. Target tasks and SCM progress handling use the epoch to
 * reject stale lower-epoch commands, reports, and chunk responses.
 *
 * <p>The assignment lifecycle tracks SCM's ownership of the cross-DC work for
 * one container. It starts when SCM chooses a host-DC target for an open source
 * container and ends after the promoted host-DC replica is visible as a normal
 * closed replica. While the assignment is not {@link State#PROMOTED}, SCM owns
 * the DR work: it can reissue incremental target-pull, promote, fallback
 * cleanup, or fallback full-copy commands after restart. Normal placement must
 * not count a DR target replica as a healthy closed replica. If SCM falls
 * back to full-container copy, that copy is still part of this DR assignment
 * until SCM observes the assigned target as a normal caught-up closed replica.
 * Once the assignment reaches {@link State#PROMOTED}, cross-DC async
 * replication is complete and later replica placement is handled by the normal
 * container placement policy.
 *
 * <pre>
 * ****************************************************************************
 * Within-Epoch DR Assignment Life Cycle                                      *
 *                                                                            *
 * Event and State Transition Mapping:                                        *
 *                                                                            *
 * State: OPEN --------------------------> CLOSED_CATCHING_UP                  *
 * Event:                SOURCE_CLOSED                                         *
 *                                                                            *
 * State: CLOSED_CATCHING_UP ------------> PROMOTING                          *
 * Event:                    START_PROMOTION                                   *
 *                                                                            *
 * State: PROMOTING ---------------------> PROMOTED                           *
 * Event:                TARGET_REPLICA_PROMOTED                              *
 *                                                                            *
 * State: OPEN/CLOSED_CATCHING_UP                                              *
 *                         -------------> FALLBACK_COPY_PENDING                *
 * Event:                    FALLBACK_REQUIRED                                 *
 *                                                                            *
 * State: FALLBACK_COPY_PENDING ---------> PROMOTED                           *
 * Event:                TARGET_REPLICA_PROMOTED                              *
 *                                                                            *
 * DR Assignment State Flow:                                                  *
 *                                                                            *
 * [OPEN] --(SOURCE_CLOSED)--> [CLOSED_CATCHING_UP]                           *
 *                                  |                                         *
 *                           (START_PROMOTION)                                 *
 *                                  |                                         *
 *                                  v                                         *
 *                             [PROMOTING]                                     *
 *                                  |                                         *
 *                      (TARGET_REPLICA_PROMOTED)                              *
 *                                  |                                         *
 *                                  v                                         *
 *                             [PROMOTED]                                      *
 *                                                                            *
 * [OPEN] -------------------------\                                           *
 * [CLOSED_CATCHING_UP] ------------> [FALLBACK_COPY_PENDING]                 *
 *                   (FALLBACK_REQUIRED)          |                            *
 *                                     (TARGET_REPLICA_PROMOTED)               *
 *                                                 |                            *
 *                                                 v                            *
 *                                            [PROMOTED]                       *
 *                                                                            *
 * Cross-Epoch Reassignment State Mapping:                                    *
 *                                                                            *
 * [OPEN] -------------------------------> [OPEN]                             *
 * [CLOSED_CATCHING_UP] -----------------> [CLOSED_CATCHING_UP]               *
 * [PROMOTING] --------------------------> [CLOSED_CATCHING_UP]               *
 * [FALLBACK_COPY_PENDING] --------------> [FALLBACK_COPY_PENDING]            *
 * [PROMOTED] ----------------------------> invalid                           *
 *                                                                            *
 * Reassignment replaces the target and increments the assignment epoch.      *
 * It is not a backward transition within the lifecycle of one epoch.         *
 *                                                                            *
 * ****************************************************************************
 * </pre>
 */
public final class SCMDRReplicationAssignment {
  private static final StateMachine<State, Event> LIFECYCLE =
      newLifecycleStateMachine();
  private static final StateMachine<State, ReassignmentEvent> REASSIGNMENT =
      newReassignmentStateMachine();
  private static final Codec<SCMDRReplicationAssignment> CODEC =
      new DelegatedCodec<>(
          Proto2Codec.get(SCMDRProtocol.SCMDRReplicationAssignmentProto
              .getDefaultInstance()),
          SCMDRReplicationAssignment::fromProtobuf,
          SCMDRReplicationAssignment::toProtobuf,
          SCMDRReplicationAssignment.class, DelegatedCodec.CopyType.SHALLOW);

  private final long containerID;
  private final long assignmentEpoch;
  private final List<DatanodeDetails> sourceDns;
  private final DatanodeDetails targetDn;
  private final String sourceDataCenter;
  private final String targetDataCenter;
  private final long sourceBlockCommitSequenceId;
  private final State state;
  private final long createdTime;
  private final long stateEnterTime;
  private final State previousState;
  private final long previousStateEnterTime;
  private final long updatedTime;
  private final int reassignmentCount;

  @SuppressWarnings("checkstyle:ParameterNumber")
  private SCMDRReplicationAssignment(long containerID, long assignmentEpoch,
      List<DatanodeDetails> sourceDns, DatanodeDetails targetDn,
      String sourceDataCenter, String targetDataCenter,
      long sourceBlockCommitSequenceId,
      State state, long createdTime, long stateEnterTime, State previousState,
      long previousStateEnterTime, long updatedTime,
      int reassignmentCount) {
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.sourceDns = Collections.unmodifiableList(new ArrayList<>(sourceDns));
    this.targetDn = targetDn;
    this.sourceDataCenter = sourceDataCenter;
    this.targetDataCenter = targetDataCenter;
    this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
    this.state = state;
    this.createdTime = createdTime;
    this.stateEnterTime = stateEnterTime;
    this.previousState = previousState;
    this.previousStateEnterTime = previousStateEnterTime;
    this.updatedTime = updatedTime;
    this.reassignmentCount = reassignmentCount;
  }

  public long getContainerID() {
    return containerID;
  }

  public long getAssignmentEpoch() {
    return assignmentEpoch;
  }

  public List<DatanodeDetails> getSourceDns() {
    return sourceDns;
  }

  public DatanodeDetails getTargetDn() {
    return targetDn;
  }

  public String getSourceDataCenter() {
    return sourceDataCenter;
  }

  public String getTargetDataCenter() {
    return targetDataCenter;
  }

  public long getSourceBlockCommitSequenceId() {
    return sourceBlockCommitSequenceId;
  }

  public State getState() {
    return state;
  }

  public long getCreatedTime() {
    return createdTime;
  }

  public long getStateEnterTime() {
    return stateEnterTime;
  }

  public State getPreviousState() {
    return previousState;
  }

  public long getPreviousStateEnterTime() {
    return previousStateEnterTime;
  }

  public long getUpdatedTime() {
    return updatedTime;
  }

  public int getReassignmentCount() {
    return reassignmentCount;
  }

  public SCMDRReplicationAssignment withSourceBlockCommitSequenceId(long bcsId,
      long now) throws InvalidStateTransitionException {
    SCMDRReplicationAssignment.Builder transitioned = applyEvent(Event.SOURCE_CLOSED, now);
    return transitioned
        .setSourceBlockCommitSequenceId(bcsId)
        .build();
  }

  public SCMDRReplicationAssignment withFallbackRequired(long bcsId,
      long now) throws InvalidStateTransitionException {
    SCMDRReplicationAssignment.Builder builder = applyEvent(Event.FALLBACK_REQUIRED, now);
    return builder
        .setSourceBlockCommitSequenceId(bcsId)
        .build();
  }

  public SCMDRReplicationAssignment withState(State newState, long now) {
    if (state == newState) {
      return this;
    }
    return toBuilder()
        .setState(newState)
        .setStateEnterTime(now)
        .setPreviousState(state)
        .setPreviousStateEnterTime(stateEnterTime)
        .setUpdatedTime(now)
        .build();
  }

  public SCMDRReplicationAssignment.Builder applyEvent(Event event, long now) throws InvalidStateTransitionException {
    State newState = LIFECYCLE.getNextState(state, event);
    if (state == newState) {
      return toBuilder();
    }
    return toBuilder()
        .setState(newState)
        .setStateEnterTime(now)
        .setPreviousState(state)
        .setPreviousStateEnterTime(stateEnterTime)
        .setUpdatedTime(now);
  }

  /**
   * Returns the initial state for an assignment that supersedes this one with
   * a new target and a higher epoch.
   *
   * @throws InvalidStateTransitionException if this assignment is terminal
   */
  State getReassignmentState()
      throws InvalidStateTransitionException {
    return REASSIGNMENT.getNextState(
        state, ReassignmentEvent.REASSIGN_TARGET);
  }

  public SCMDRProtocol.SCMDRReplicationAssignmentProto toProtobuf() {
    SCMDRProtocol.SCMDRReplicationAssignmentProto.Builder builder =
        SCMDRProtocol.SCMDRReplicationAssignmentProto.newBuilder()
            .setContainerID(containerID)
            .setAssignmentEpoch(assignmentEpoch)
            .setTargetDn(targetDn.getProtoBufMessage())
            .setSourceDataCenter(sourceDataCenter)
            .setTargetDataCenter(targetDataCenter)
            .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
            .setState(toProtoState(state))
            .setCreatedTime(createdTime)
            .setStateEnterTime(stateEnterTime)
            .setPreviousState(toProtoState(previousState))
            .setPreviousStateEnterTime(previousStateEnterTime)
            .setUpdatedTime(updatedTime)
            .setReassignmentCount(reassignmentCount);
    for (DatanodeDetails sourceDn : sourceDns) {
      builder.addSourceDns(sourceDn.getProtoBufMessage());
    }
    return builder.build();
  }

  public static SCMDRReplicationAssignment fromProtobuf(
      SCMDRProtocol.SCMDRReplicationAssignmentProto proto) {
    List<DatanodeDetails> sources = new ArrayList<>();
    for (int i = 0; i < proto.getSourceDnsCount(); i++) {
      sources.add(DatanodeDetails.getFromProtoBuf(proto.getSourceDns(i)));
    }
    State state = fromProtoState(proto.getState());
    return new Builder()
        .setContainerID(proto.getContainerID())
        .setAssignmentEpoch(proto.getAssignmentEpoch())
        .setSourceDns(sources)
        .setTargetDn(DatanodeDetails.getFromProtoBuf(proto.getTargetDn()))
        .setSourceDataCenter(proto.hasSourceDataCenter() ? proto.getSourceDataCenter() : "")
        .setTargetDataCenter(proto.hasTargetDataCenter() ? proto.getTargetDataCenter() : "")
        .setSourceBlockCommitSequenceId(proto.getSourceBlockCommitSequenceId())
        .setState(state)
        .setCreatedTime(proto.getCreatedTime())
        .setStateEnterTime(proto.getStateEnterTime())
        .setPreviousState(proto.hasPreviousState() ? fromProtoState(proto.getPreviousState()) :
            state)
        .setPreviousStateEnterTime(proto.getPreviousStateEnterTime())
        .setUpdatedTime(proto.getUpdatedTime())
        .setReassignmentCount(proto.getReassignmentCount())
        .build();
  }

  public static Codec<SCMDRReplicationAssignment> getCodec() {
    return CODEC;
  }

  static SCMDRProtocol.SCMDRReplicationAssignmentProto.State toProtoState(
      State state) {
    return SCMDRProtocol.SCMDRReplicationAssignmentProto.State.valueOf(
        state.name());
  }

  static State fromProtoState(
      SCMDRProtocol.SCMDRReplicationAssignmentProto.State state) {
    return State.valueOf(state.name());
  }

  static Event fromProtoEvent(
      SCMDRProtocol.SCMDRReplicationAssignmentProto.Event event) {
    return Event.valueOf(event.name());
  }

  private static StateMachine<State, Event> newLifecycleStateMachine() {
    StateMachine<State, Event> stateMachine =
        new StateMachine<>(State.OPEN, EnumSet.of(State.PROMOTED));
    stateMachine.addTransition(State.OPEN, State.CLOSED_CATCHING_UP,
        Event.SOURCE_CLOSED);
    stateMachine.addTransition(State.CLOSED_CATCHING_UP, State.PROMOTING,
        Event.START_PROMOTION);
    stateMachine.addTransition(State.PROMOTING, State.PROMOTED,
        Event.TARGET_REPLICA_PROMOTED);
    stateMachine.addTransition(State.OPEN, State.FALLBACK_COPY_PENDING,
        Event.FALLBACK_REQUIRED);
    stateMachine.addTransition(State.CLOSED_CATCHING_UP,
        State.FALLBACK_COPY_PENDING, Event.FALLBACK_REQUIRED);
    stateMachine.addTransition(State.FALLBACK_COPY_PENDING, State.PROMOTED,
        Event.TARGET_REPLICA_PROMOTED);
    return stateMachine;
  }

  private static StateMachine<State, ReassignmentEvent>
      newReassignmentStateMachine() {
    StateMachine<State, ReassignmentEvent> stateMachine =
        new StateMachine<>(State.OPEN, EnumSet.noneOf(State.class));
    stateMachine.addTransition(State.OPEN, State.OPEN,
        ReassignmentEvent.REASSIGN_TARGET);
    stateMachine.addTransition(State.CLOSED_CATCHING_UP,
        State.CLOSED_CATCHING_UP, ReassignmentEvent.REASSIGN_TARGET);
    stateMachine.addTransition(State.PROMOTING, State.CLOSED_CATCHING_UP,
        ReassignmentEvent.REASSIGN_TARGET);
    stateMachine.addTransition(State.FALLBACK_COPY_PENDING,
        State.FALLBACK_COPY_PENDING, ReassignmentEvent.REASSIGN_TARGET);
    return stateMachine;
  }

  @Override
  public String toString() {
    return "SCMDRReplicationAssignment{" +
        "containerID=" + containerID +
        ", assignmentEpoch=" + assignmentEpoch +
        ", sourceDns=" + sourceDns +
        ", targetDn=" + targetDn +
        ", sourceDataCenter='" + sourceDataCenter + '\'' +
        ", targetDataCenter='" + targetDataCenter + '\'' +
        ", sourceBlockCommitSequenceId=" + sourceBlockCommitSequenceId +
        ", state=" + state +
        ", createdTime=" + createdTime +
        ", stateEnterTime=" + stateEnterTime +
        ", previousState=" + previousState +
        ", previousStateEnterTime=" + previousStateEnterTime +
        ", updatedTime=" + updatedTime +
        '}';
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    SCMDRReplicationAssignment that = (SCMDRReplicationAssignment) o;
    return containerID == that.containerID && assignmentEpoch == that.assignmentEpoch &&
        sourceBlockCommitSequenceId == that.sourceBlockCommitSequenceId &&
        createdTime == that.createdTime &&
        stateEnterTime == that.stateEnterTime && previousStateEnterTime == that.previousStateEnterTime &&
        updatedTime == that.updatedTime &&
        Objects.equals(sourceDns, that.sourceDns) &&
        Objects.equals(targetDn, that.targetDn) &&
        Objects.equals(sourceDataCenter, that.sourceDataCenter) &&
        Objects.equals(targetDataCenter, that.targetDataCenter) && state == that.state &&
        previousState == that.previousState;
  }

  @Override
  public int hashCode() {
    return Objects.hash(containerID, assignmentEpoch, sourceDns, targetDn, sourceDataCenter, targetDataCenter,
        sourceBlockCommitSequenceId, state, createdTime, stateEnterTime, previousState,
        previousStateEnterTime, updatedTime);
  }

  /**
   * Persisted DR assignment lifecycle state.
   */
  public enum State {
    /**
     * The source container is still open and SCM has assigned a host-DC target
     * to pull incremental block deltas from the source datanodes. The target
     * replica remains DR and is not eligible for normal placement counts.
     */
    OPEN,

    /**
     * The source container has closed, so the final source BCSID is known. SCM
     * keeps the target pull active until the target's durable BCSID catches up
     * to the source final BCSID.
     */
    CLOSED_CATCHING_UP,

    /**
     * SCM accepted matching source and target container data checksums and sent
     * or may reissue the promotion command. This persisted state is sufficient
     * proof that checksum validation succeeded for the assignment epoch.
     */
    PROMOTING,

    /**
     * SCM has observed the assigned target as a normal caught-up closed replica.
     * Cross-DC async replication no longer owns the replica's lifecycle; normal
     * container placement and later retention cleanup handle any remaining work.
     */
    PROMOTED,

    /**
     * Incremental DR cannot continue, so SCM commands the target DN to remove
     * any matching partial DR replica and start a normal full-container
     * copy from the source datanodes. SCM periodically resends the fallback
     * copy command while this state persists.
     */
    FALLBACK_COPY_PENDING;

    /** Is this {@link State#OPEN} or {@link State#CLOSED_CATCHING_UP}? */
    public boolean isOpenOrClosedCatchingUp() {
      return States.OPEN_OR_CLOSED_CATCHING_UP.contains(this);
    }

    /**
     * Is this {@link State#CLOSED_CATCHING_UP} or
     * {@link State#PROMOTING}?
     */
    public boolean isClosedCatchingUpOrPromoting() {
      return States.CLOSED_CATCHING_UP_OR_PROMOTING.contains(this);
    }

    /**
     * Is this {@link State#PROMOTING} or
     * {@link State#FALLBACK_COPY_PENDING}?
     */
    public boolean isPromotingOrFallbackCopyPending() {
      return States.PROMOTING_OR_FALLBACK_COPY_PENDING.contains(this);
    }

    /**
     * Is this {@link State#FALLBACK_COPY_PENDING} or
     * {@link State#PROMOTED}?
     */
    public boolean isFallbackCopyPendingOrPromoted() {
      return States.FALLBACK_COPY_PENDING_OR_PROMOTED.contains(this);
    }
  }

  /**
   * Common DR assignment lifecycle state sets.
   */
  public static final class States {
    public static final Set<State> OPEN_OR_CLOSED_CATCHING_UP =
        Collections.unmodifiableSet(
            EnumSet.of(State.OPEN, State.CLOSED_CATCHING_UP));

    public static final Set<State> CLOSED_CATCHING_UP_OR_PROMOTING =
        Collections.unmodifiableSet(
            EnumSet.of(State.CLOSED_CATCHING_UP, State.PROMOTING));

    public static final Set<State> PROMOTING_OR_FALLBACK_COPY_PENDING =
        Collections.unmodifiableSet(
            EnumSet.of(State.PROMOTING, State.FALLBACK_COPY_PENDING));

    public static final Set<State> FALLBACK_COPY_PENDING_OR_PROMOTED =
        Collections.unmodifiableSet(
            EnumSet.of(State.FALLBACK_COPY_PENDING, State.PROMOTED));

    private States() {
      // no instances
    }
  }

  /**
   * Validated event that moves a DR assignment through its lifecycle.
   */
  public enum Event {
    /**
     * The source container reached CLOSED and SCM recorded its final source
     * BCSID on the assignment.
     */
    SOURCE_CLOSED,

    /**
     * The target matched the pinned CLOSED source replica's container data
     * checksum, so SCM can start target promotion.
     */
    START_PROMOTION,

    /**
     * SCM observed the assigned target as a normal caught-up closed replica.
     */
    TARGET_REPLICA_PROMOTED,

    /**
     * The target reported that incremental DR cannot continue, so SCM must
     * fall back to full-container copy for this assignment.
     */
    FALLBACK_REQUIRED
  }

  private enum ReassignmentEvent {
    REASSIGN_TARGET
  }

  public Builder toBuilder() {
    return new Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setSourceDns(sourceDns)
        .setTargetDn(targetDn)
        .setSourceDataCenter(sourceDataCenter)
        .setTargetDataCenter(targetDataCenter)
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setState(state)
        .setCreatedTime(createdTime)
        .setStateEnterTime(stateEnterTime)
        .setPreviousState(previousState)
        .setPreviousStateEnterTime(previousStateEnterTime)
        .setUpdatedTime(updatedTime)
        .setReassignmentCount(reassignmentCount);
  }

  /**
   * Builder class for SCMDRReplicationAssignment.
   */
  public static class Builder {
    private long containerID;
    private long assignmentEpoch;
    private List<DatanodeDetails> sourceDns;
    private DatanodeDetails targetDn;
    private String sourceDataCenter;
    private String targetDataCenter;
    private long sourceBlockCommitSequenceId;
    private State state;
    private long createdTime;
    private long stateEnterTime;
    private State previousState;
    private long previousStateEnterTime;
    private long updatedTime;
    private int reassignmentCount;

    public Builder() {
      // Default values
      sourceDns = new ArrayList<>();
      sourceBlockCommitSequenceId = -1;
      reassignmentCount = 0;
    }

    public Builder setContainerID(long containerID) {
      this.containerID = containerID;
      return this;
    }

    public Builder setAssignmentEpoch(long assignmentEpoch) {
      this.assignmentEpoch = assignmentEpoch;
      return this;
    }

    public Builder setSourceDns(List<DatanodeDetails> sourceDns) {
      this.sourceDns = sourceDns;
      return this;
    }

    public Builder setTargetDn(DatanodeDetails targetDn) {
      this.targetDn = targetDn;
      return this;
    }

    public Builder setSourceDataCenter(String sourceDataCenter) {
      this.sourceDataCenter = sourceDataCenter;
      return this;
    }

    public Builder setTargetDataCenter(String targetDataCenter) {
      this.targetDataCenter = targetDataCenter;
      return this;
    }

    public Builder setSourceBlockCommitSequenceId(long sourceBlockCommitSequenceId) {
      this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
      return this;
    }

    public Builder setState(State state) {
      this.state = state;
      return this;
    }

    public Builder setCreatedTime(long createdTime) {
      this.createdTime = createdTime;
      return this;
    }

    public Builder setStateEnterTime(long stateEnterTime) {
      this.stateEnterTime = stateEnterTime;
      return this;
    }

    public Builder setPreviousState(State previousState) {
      this.previousState = previousState;
      return this;
    }

    public Builder setPreviousStateEnterTime(long previousStateEnterTime) {
      this.previousStateEnterTime = previousStateEnterTime;
      return this;
    }

    public Builder setUpdatedTime(long updatedTime) {
      this.updatedTime = updatedTime;
      return this;
    }

    public Builder setReassignmentCount(int reassignmentCount) {
      this.reassignmentCount = reassignmentCount;
      return this;
    }

    public SCMDRReplicationAssignment build() {
      Preconditions.checkState(containerID != 0);
      Preconditions.checkState(assignmentEpoch != 0);
      Objects.requireNonNull(sourceDns, "sourceDns");
      Objects.requireNonNull(targetDn, "targetDn");
      Objects.requireNonNull(sourceDataCenter, "sourceDataCenter");
      Objects.requireNonNull(targetDataCenter, "targetDataCenter");
      Preconditions.checkState(sourceBlockCommitSequenceId >= 0);
      Preconditions.checkState(reassignmentCount >= 0);
      Objects.requireNonNull(state, "state");
      return new SCMDRReplicationAssignment(
          containerID, assignmentEpoch, sourceDns, targetDn, sourceDataCenter,
          targetDataCenter, sourceBlockCommitSequenceId,
          state, createdTime, stateEnterTime, previousState, previousStateEnterTime, updatedTime,
          reassignmentCount);
    }
  }
}
