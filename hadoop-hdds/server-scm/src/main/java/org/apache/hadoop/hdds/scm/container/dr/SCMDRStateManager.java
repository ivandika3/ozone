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

import java.io.IOException;
import java.util.Collection;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.SCMRatisProtocol.RequestType;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.ha.SCMHandler;
import org.apache.hadoop.hdds.scm.metadata.Replicate;
import org.apache.hadoop.hdds.utils.db.Table;

/**
 * Ratis-backed state owner for restart-survivable SCM DR state.
 *
 * <p>Concurrency model: methods annotated with {@link Replicate} are invoked
 * through {@code SCMHAInvocationHandler}. The caller submits the request to
 * Ratis and waits for the local state machine to apply it on the
 * StateMachineUpdater thread. Implementations of replicated methods must not
 * invoke another replicated method and callers must not hold locks that the
 * applied method also needs. Durable assignment/checkpoint serialization should
 * be implemented inside this state owner, not by wrapping replicated calls in
 * caller-side locks.
 */
public interface SCMDRStateManager extends SCMHandler {
  /**
   * Persists a new DR assignment only when no assignment currently exists for
   * the container.
   *
   * <p>This is used by open-container assignment creation to fence races with
   * reassignment, source-close transitions, and concurrent create attempts. A
   * caller that receives {@code null} lost the create race and must re-read the
   * current assignment instead of sending commands for the stale candidate.
   *
   * @param assignment assignment protobuf to decode and store
   * @return the stored assignment protobuf, or {@code null} when an assignment
   *     already exists for the container
   * @throws IOException if the assignment cannot be persisted
   */
  @Replicate
  SCMDRProtocol.SCMDRReplicationAssignmentProto putAssignmentIfAbsent(
      SCMDRProtocol.SCMDRReplicationAssignmentProto assignment)
      throws IOException;

  /**
   * Applies a lifecycle event to an existing DR assignment.
   *
   * @param containerID container whose assignment should transition
   * @param expectedEpoch assignment epoch required for fencing
   * @param event lifecycle event to apply
   * @param now SCM leader time used for state timestamps
   * @param finalBlockCommitSequenceId final source BCSID for source-close
   *     transitions, or {@code null} when unchanged
   * @return If the transition is successful, return the updated assignment.
   *         If the assignment does not exist, return null
   *         If the expectedEpoch does not match the current assignment epoch
   *         return the existing assignment. If the event is invalid for the
   *         current assignment state, log and return the existing assignment.
   * @throws IOException if the assignment cannot be loaded or persisted
   */
  @Replicate
  SCMDRProtocol.SCMDRReplicationAssignmentProto transitionAssignment(
      HddsProtos.ContainerID containerID, Long expectedEpoch,
      SCMDRProtocol.SCMDRReplicationAssignmentProto.Event event, Long now,
      Long finalBlockCommitSequenceId)
      throws IOException;

  /**
   * Atomically supersedes a current assignment with a higher-epoch assignment
   * and records cleanup work for the old DR target.
   *
   * @param containerID container whose assignment should be superseded
   * @param expectedEpoch current assignment epoch required for fencing
   * @param newAssignment replacement assignment protobuf
   * @param staleCleanup stale cleanup protobuf for the superseded target
   * @return stored current or replacement assignment protobuf
   * @throws IOException if the mutation cannot be persisted
   */
  @Replicate
  SCMDRProtocol.SCMDRReplicationAssignmentProto reassignAssignment(
      HddsProtos.ContainerID containerID, Long expectedEpoch,
      SCMDRProtocol.SCMDRReplicationAssignmentProto newAssignment,
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto staleCleanup)
      throws IOException;

  /**
   * Atomically abandons an unfinished assignment and records cleanup work for
   * its DR target.
   *
   * <p>The caller verifies abandonment eligibility and the feature gate
   * before submitting this replicated mutation. The expected epoch and cleanup
   * record are validated again here so concurrent assignment changes cannot
   * delete newer state.
   *
   * @param containerID container whose assignment should be abandoned
   * @param expectedEpoch current assignment epoch required for fencing
   * @param staleCleanup cleanup work for the abandoned target
   * @return the stored cleanup protobuf, or {@code null} when validation fails
   * @throws IOException if the mutation cannot be persisted
   */
  @Replicate
  SCMDRProtocol.SCMDRStaleReplicaCleanupProto
      abandonAssignment(
      HddsProtos.ContainerID containerID, Long expectedEpoch,
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto staleCleanup)
      throws IOException;

  /**
   * Persists durable DR progress evidence through SCM Ratis.
   *
   * <p>Accepted progress reports are always recorded first in the volatile
   * progress map via {@link #putProgress(SCMDRProgressState)}. SCM persists a
   * checkpoint when either the coarse checkpoint interval elapses, or when the
   * target reports a lifecycle-significant durable status that SCM must not
   * lose across restart: {@code CAUGHT_UP_CLOSED} or
   * {@code FALLBACK_REQUIRED}. Routine progress statuses such as
   * {@code STREAMING}, {@code CAUGHT_UP}, {@code NO_NEW_DELTAS},
   * {@code FAILED}, and {@code UNKNOWN} remain map-only until the interval
   * checkpoint writes the latest snapshot.
   *
   * <p>The checkpoint is ignored when it does not match the active assignment
   * epoch or assignment target. This keeps stale target reports from reviving
   * progress after an assignment has moved on.
   *
   * @param checkpoint checkpoint protobuf to decode and store
   * @throws IOException if the checkpoint cannot be persisted
   */
  @Replicate
  void putProgressCheckpoint(
      SCMDRProtocol.SCMDRProgressCheckpointProto checkpoint)
      throws IOException;

  /**
   * Persists stale DR replica cleanup work through SCM Ratis.
   *
   * @param cleanup stale cleanup protobuf to decode and store
   * @throws IOException if the cleanup row cannot be persisted
   */
  @Replicate
  void putStaleReplicaCleanup(
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto cleanup)
      throws IOException;

  /**
   * Deletes a stale DR replica cleanup row through SCM Ratis.
   *
   * @param cleanupKey cleanup row key
   * @throws IOException if the cleanup row cannot be deleted
   */
  @Replicate
  void deleteStaleReplicaCleanup(String cleanupKey) throws IOException;

  /**
   * Deletes a DR assignment and its progress checkpoint through SCM Ratis.
   *
   * @param containerID container whose DR state should be deleted
   * @param expectedEpoch assignment epoch required for fencing
   * @return {@code true} when the expected assignment was deleted
   * @throws IOException if the state cannot be deleted
   */
  @Replicate
  Boolean deleteState(HddsProtos.ContainerID containerID, Long expectedEpoch)
      throws IOException;

  /**
   * Returns the current assignment for a container.
   *
   * @param containerID container ID
   * @return assignment, or {@code null} when none exists
   */
  SCMDRReplicationAssignment getAssignment(ContainerID containerID);

  /**
   * Returns a snapshot of all current assignments.
   *
   * @return current assignments
   */
  Collection<SCMDRReplicationAssignment> getAssignments();

  Collection<SCMDRReplicationAssignment> getAssignmentsAfter(
      ContainerID startContainerID, int count);

  /**
   * Returns the persisted progress checkpoint for a container.
   *
   * @param containerID container ID
   * @return progress checkpoint, or {@code null} when none exists
   */
  SCMDRProgressCheckpoint getProgressCheckpoint(ContainerID containerID);

  /**
   * Returns a snapshot of all persisted progress checkpoints.
   *
   * @return current progress checkpoints
   */
  Collection<SCMDRProgressCheckpoint> getProgressCheckpoints();

  /**
   * Returns a stale cleanup work item by key.
   *
   * @param cleanupKey cleanup row key
   * @return cleanup row, or {@code null} when none exists
   */
  SCMDRStaleReplicaCleanup getStaleReplicaCleanup(String cleanupKey);

  /**
   * Returns a snapshot of persisted stale cleanup work.
   *
   * @return stale cleanup rows
   */
  Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups();

  /**
   * Returns a snapshot of persisted stale cleanup work for a container.
   *
   * @param containerID container ID
   * @return stale cleanup rows for the container
   */
  Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups(ContainerID containerID);

  /**
   * Stores the latest volatile DR progress report for a container.
   *
   * @param progress volatile progress state
   * @return stored progress state, or {@code null} when there is no matching
   *     live assignment
   */
  SCMDRProgressState putProgress(SCMDRProgressState progress);

  /**
   * Returns the latest volatile progress state for a container.
   *
   * @param containerID container ID
   * @return progress state, or {@code null} when none exists
   */
  SCMDRProgressState getProgress(ContainerID containerID);

  /**
   * Returns a snapshot of all volatile progress states.
   *
   * @return current volatile progress states
   */
  Collection<SCMDRProgressState> getProgressStates();

  /**
   * Stores the latest volatile DR replica diagnostic report.
   *
   * @param report DR replica report
   */
  void putDrReplicaReport(SCMDRReplicationManager.DRReplicaReport report);

  /**
   * Returns the latest volatile DR replica diagnostic report for a
   * container and datanode.
   *
   * @param containerID container ID
   * @param datanode datanode that reported the DR replica
   * @return DR replica report, or {@code null} when none exists
   */
  SCMDRReplicationManager.DRReplicaReport getDrReplicaReport(
      ContainerID containerID, DatanodeDetails datanode);

  /**
   * Returns a snapshot of volatile DR replica diagnostic reports.
   *
   * @return current DR replica reports
   */
  Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports();

  /**
   * Returns a snapshot of volatile DR replica diagnostic reports for a container.
   *
   * @param containerID container ID
   * @return current DR replica reports for the container
   */
  Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports(ContainerID containerID);

  /**
   * Removes the volatile DR replica diagnostic report for a container and
   * datanode.
   *
   * @param containerID container ID
   * @param datanode datanode whose DR report should be removed
   */
  void removeDrReplicaReport(ContainerID containerID,
      DatanodeDetails datanode);

  /**
   * Reloads persisted assignments, checkpoints, and cleanup work from SCM DB
   * tables.
   *
   * @param assignmentTable DR assignment table
   * @param progressTable DR progress checkpoint table
   * @param staleReplicaCleanupTable stale DR replica cleanup table
   * @throws IOException if the tables cannot be read
   */
  void reinitialize(
      Table<ContainerID, SCMDRReplicationAssignment> assignmentTable,
      Table<ContainerID, SCMDRProgressCheckpoint> progressTable,
      Table<String, SCMDRStaleReplicaCleanup> staleReplicaCleanupTable)
      throws IOException;

  @Override
  default RequestType getType() {
    return RequestType.SCM_DR;
  }
}
