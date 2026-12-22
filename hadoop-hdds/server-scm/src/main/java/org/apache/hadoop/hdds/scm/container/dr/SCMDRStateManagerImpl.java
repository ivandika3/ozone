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
import java.util.Objects;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.ha.SCMRatisServer;
import org.apache.hadoop.hdds.scm.ha.invoker.SCMDRStateManagerInvoker;
import org.apache.hadoop.hdds.scm.metadata.DBTransactionBuffer;
import org.apache.hadoop.hdds.scm.metadata.Replicate;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.common.statemachine.InvalidStateTransitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link SCMDRStateManager} implementation backed by dedicated SCM DB tables.
 *
 * <p>Mutation methods are synchronized because assignment and checkpoint
 * updates are compound read-validate-write operations over the in-memory state
 * map and optional SCM DB transaction buffer. SCMDRReplicationManager does not
 * hold a local lock while invoking {@link Replicate} methods; Ratis
 * and these synchronized mutators are the serialization boundary for durable
 * DR lifecycle state.
 */
public class SCMDRStateManagerImpl implements SCMDRStateManager {
  private static final Logger LOG =
      LoggerFactory.getLogger(SCMDRStateManagerImpl.class);

  private Table<ContainerID, SCMDRReplicationAssignment> assignmentTable;
  private Table<ContainerID, SCMDRProgressCheckpoint> progressTable;
  private Table<String, SCMDRStaleReplicaCleanup> staleReplicaCleanupTable;
  private final DBTransactionBuffer transactionBuffer;
  private final SCMDRStateMap stateMap = new SCMDRStateMap();

  SCMDRStateManagerImpl(
      Table<ContainerID, SCMDRReplicationAssignment> assignmentTable,
      Table<ContainerID, SCMDRProgressCheckpoint> progressTable,
      Table<String, SCMDRStaleReplicaCleanup> staleReplicaCleanupTable,
      DBTransactionBuffer transactionBuffer) throws IOException {
    this.assignmentTable = assignmentTable;
    this.progressTable = progressTable;
    this.staleReplicaCleanupTable = staleReplicaCleanupTable;
    this.transactionBuffer = transactionBuffer;
    loadFromTables();
  }

  @Override
  public synchronized SCMDRProtocol.SCMDRReplicationAssignmentProto putAssignmentIfAbsent(
      SCMDRProtocol.SCMDRReplicationAssignmentProto assignment)
      throws IOException {
    SCMDRReplicationAssignment decoded = SCMDRReplicationAssignment.fromProtobuf(assignment);
    ContainerID containerID = ContainerID.valueOf(decoded.getContainerID());
    SCMDRReplicationAssignment current = stateMap.getAssignment(containerID);
    if (current != null) {
      LOG.debug("Skipped DR assignment create for container {} epoch {} " +
              "because current epoch {} state {} already exists",
          decoded.getContainerID(), decoded.getAssignmentEpoch(),
          current.getAssignmentEpoch(), current.getState());
      return null;
    }
    SCMDRProgressCheckpoint checkpoint = stateMap.getProgressCheckpoint(containerID);
    transactionBuffer.addToBuffer(assignmentTable, containerID, decoded);
    if (checkpoint != null &&
        checkpoint.getAssignmentEpoch() != decoded.getAssignmentEpoch()) {
      transactionBuffer.removeFromBuffer(progressTable, containerID);
    }
    stateMap.putAssignment(containerID, decoded);
    LOG.debug("Created DR assignment for container {} epoch {} state {} " +
            "sourceDC {} targetDC {} target {} sourceBCSID {}",
        decoded.getContainerID(), decoded.getAssignmentEpoch(),
        decoded.getState(), decoded.getSourceDataCenter(),
        decoded.getTargetDataCenter(), decoded.getTargetDn().getUuidString(),
        decoded.getSourceBlockCommitSequenceId());
    return decoded.toProtobuf();
  }

  @Override
  public synchronized SCMDRProtocol.SCMDRReplicationAssignmentProto transitionAssignment(
      HddsProtos.ContainerID containerIDProto, Long expectedEpoch,
      SCMDRProtocol.SCMDRReplicationAssignmentProto.Event event, Long now,
      Long finalBlockCommitSequenceId)
      throws IOException {
    ContainerID containerID = ContainerID.valueOf(containerIDProto.getId());
    SCMDRReplicationAssignment current = stateMap.getAssignment(containerID);
    // Assignment epoch fences the assignment identity, not the lifecycle state.
    // All lifecycle transitions keep the same epoch. A future reassignment gets
    // a higher epoch only when a new assignment is created after the old state
    // is deleted. The assignment state machine validates whether the event is
    // legal for the current state; callers should not allocate a new epoch from
    // this replicated path since epoch allocation may itself require Ratis.
    if (current == null || current.getAssignmentEpoch() != expectedEpoch) {
      return current == null ? null : current.toProtobuf();
    }

    SCMDRReplicationAssignment updated;
    SCMDRReplicationAssignment.Event decodedEvent =
        SCMDRReplicationAssignment.fromProtoEvent(event);
    try {
      if (decodedEvent == SCMDRReplicationAssignment.Event.SOURCE_CLOSED) {
        updated = current.withSourceBlockCommitSequenceId(
            finalBlockCommitSequenceId, now);
      } else if (decodedEvent ==
          SCMDRReplicationAssignment.Event.FALLBACK_REQUIRED) {
        updated = current.withFallbackRequired(finalBlockCommitSequenceId, now);
      } else {
        updated = current.applyEvent(decodedEvent, now).build();
      }
    } catch (InvalidStateTransitionException ex) {
      LOG.warn("Ignoring invalid DR assignment transition for container {} " +
              "epoch {} for event {} at state {}",
          current.getContainerID(), current.getAssignmentEpoch(),
          decodedEvent, current.getState(), ex);
      return current.toProtobuf();
    }
    transactionBuffer.addToBuffer(assignmentTable, containerID, updated);
    stateMap.putAssignment(containerID, updated);
    LOG.debug("Transitioned DR assignment for container {} epoch {} via {} " +
            "from {} to {} target {} sourceBCSID {} finalBCSID {}",
        updated.getContainerID(), updated.getAssignmentEpoch(), decodedEvent,
        current.getState(), updated.getState(),
        updated.getTargetDn().getUuidString(),
        updated.getSourceBlockCommitSequenceId(), finalBlockCommitSequenceId);
    return updated.toProtobuf();
  }

  @Override
  public synchronized SCMDRProtocol.SCMDRReplicationAssignmentProto
      reassignAssignment(
      HddsProtos.ContainerID containerIDProto, Long expectedEpoch,
      SCMDRProtocol.SCMDRReplicationAssignmentProto newAssignmentProto,
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto staleCleanupProto)
      throws IOException {
    ContainerID containerID = ContainerID.valueOf(containerIDProto.getId());
    SCMDRReplicationAssignment current = stateMap.getAssignment(containerID);
    if (current == null || current.getAssignmentEpoch() != expectedEpoch) {
      return current == null ? null : current.toProtobuf();
    }
    SCMDRReplicationAssignment newAssignment =
        SCMDRReplicationAssignment.fromProtobuf(newAssignmentProto);
    SCMDRStaleReplicaCleanup staleCleanup =
        SCMDRStaleReplicaCleanup.fromProtobuf(staleCleanupProto);
    if (!isValidReassignment(current, newAssignment, staleCleanup)) {
      return current.toProtobuf();
    }
    if (newAssignment.getContainerID() != containerID.getId() ||
        newAssignment.getAssignmentEpoch() <= current.getAssignmentEpoch()) {
      LOG.warn("Ignoring DR reassignment for container {} because replacement " +
              "epoch {} is not higher than current epoch {}",
          containerID.getId(), newAssignment.getAssignmentEpoch(),
          current.getAssignmentEpoch());
      return current.toProtobuf();
    }
    if (staleCleanup.getContainerID() != containerID.getId() ||
        staleCleanup.getStaleAssignmentEpoch() != current.getAssignmentEpoch() ||
        staleCleanup.getSupersedingAssignmentEpoch() !=
            newAssignment.getAssignmentEpoch()) {
      LOG.warn("Ignoring DR reassignment for container {} because stale " +
              "cleanup fencing does not match current epoch {} and " +
              "replacement epoch {}",
          containerID.getId(), current.getAssignmentEpoch(),
          newAssignment.getAssignmentEpoch());
      return current.toProtobuf();
    }

    transactionBuffer.addToBuffer(assignmentTable, containerID,
        newAssignment);
    transactionBuffer.addToBuffer(staleReplicaCleanupTable,
        staleCleanup.getKey(), staleCleanup);
    stateMap.putAssignment(containerID, newAssignment);
    stateMap.removeProgress(containerID);
    stateMap.putStaleReplicaCleanup(staleCleanup);
    LOG.debug("Reassigned DR container {} from target {} epoch {} to target " +
            "{} epoch {} reason {}", containerID.getId(),
        current.getTargetDn().getUuidString(), current.getAssignmentEpoch(),
        newAssignment.getTargetDn().getUuidString(),
        newAssignment.getAssignmentEpoch(), staleCleanup.getReason());
    return newAssignment.toProtobuf();
  }

  private static boolean isValidReassignment(
      SCMDRReplicationAssignment current,
      SCMDRReplicationAssignment replacement,
      SCMDRStaleReplicaCleanup staleCleanup) {
    SCMDRReplicationAssignment.State expectedState;
    try {
      expectedState = current.getReassignmentState();
    } catch (InvalidStateTransitionException ex) {
      LOG.warn("Ignoring DR reassignment for container {} epoch {} from " +
              "state {}", current.getContainerID(),
          current.getAssignmentEpoch(), current.getState());
      return false;
    }
    return replacement.getState() == expectedState &&
        replacement.getSourceDns().equals(current.getSourceDns()) &&
        Objects.equals(replacement.getSourceDataCenter(),
            current.getSourceDataCenter()) &&
        replacement.getSourceBlockCommitSequenceId() ==
            current.getSourceBlockCommitSequenceId() &&
        replacement.getReassignmentCount() ==
            current.getReassignmentCount() + 1 &&
        replacement.getPreviousState() == current.getState() &&
        replacement.getPreviousStateEnterTime() ==
            current.getStateEnterTime() &&
        !replacement.getTargetDn().equals(current.getTargetDn()) &&
        !current.getSourceDns().contains(replacement.getTargetDn()) &&
        staleCleanup.getStaleDatanode().equals(current.getTargetDn());
  }

  @Override
  public synchronized SCMDRProtocol.SCMDRStaleReplicaCleanupProto
      abandonAssignment(
      HddsProtos.ContainerID containerIDProto, Long expectedEpoch,
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto staleCleanupProto)
      throws IOException {
    ContainerID containerID = ContainerID.valueOf(containerIDProto.getId());
    SCMDRReplicationAssignment current = stateMap.getAssignment(containerID);
    if (current == null || current.getAssignmentEpoch() != expectedEpoch ||
        current.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      return null;
    }

    SCMDRStaleReplicaCleanup staleCleanup =
        SCMDRStaleReplicaCleanup.fromProtobuf(staleCleanupProto);
    if (staleCleanup.getContainerID() != containerID.getId() ||
        staleCleanup.getStaleAssignmentEpoch() != expectedEpoch ||
        staleCleanup.getSupersedingAssignmentEpoch() != 0 ||
        staleCleanup.getReason() !=
            SCMDRStaleReplicaCleanup.Reason.ABANDONED ||
        !staleCleanup.getStaleDatanode().getID().equals(
            current.getTargetDn().getID())) {
      LOG.warn("Ignoring abandonment for container {} epoch " +
              "{} because cleanup fencing does not match the assignment",
          containerID.getId(), expectedEpoch);
      return null;
    }

    transactionBuffer.addToBuffer(staleReplicaCleanupTable,
        staleCleanup.getKey(), staleCleanup);
    transactionBuffer.removeFromBuffer(progressTable, containerID);
    transactionBuffer.removeFromBuffer(assignmentTable, containerID);
    stateMap.putStaleReplicaCleanup(staleCleanup);
    stateMap.deleteState(containerID);
    LOG.debug("Abandoned DR assignment for container {} epoch " +
            "{} state {} target {} message {}",
        containerID.getId(), expectedEpoch, current.getState(),
        current.getTargetDn().getUuidString(), staleCleanup.getMessage());
    return staleCleanup.toProtobuf();
  }

  @Override
  public synchronized void putProgressCheckpoint(
      SCMDRProtocol.SCMDRProgressCheckpointProto checkpoint)
      throws IOException {
    SCMDRProgressCheckpoint decoded =
        SCMDRProgressCheckpoint.fromProtobuf(checkpoint);
    ContainerID containerID = ContainerID.valueOf(decoded.getContainerID());
    SCMDRReplicationAssignment assignment = stateMap.getAssignment(containerID);
    if (assignment == null ||
        assignment.getAssignmentEpoch() != decoded.getAssignmentEpoch()) {
      LOG.debug("Ignoring DR progress checkpoint for container {} epoch {} " +
              "without matching assignment", decoded.getContainerID(),
          decoded.getAssignmentEpoch());
      return;
    }
    if (!decoded.getTargetDatanodeUuid().isEmpty() &&
        !assignment.getTargetDn().getUuidString().equals(
            decoded.getTargetDatanodeUuid())) {
      LOG.debug("Ignoring DR progress checkpoint for container {} epoch {} " +
              "from non-target datanode {}", decoded.getContainerID(),
          decoded.getAssignmentEpoch(), decoded.getTargetDatanodeUuid());
      return;
    }

    SCMDRProgressCheckpoint existing = stateMap.getProgressCheckpoint(
        containerID);
    if (existing != null &&
        existing.getAssignmentEpoch() == decoded.getAssignmentEpoch() &&
        existing.getDurableBlockCommitSequenceId() >
            decoded.getDurableBlockCommitSequenceId()) {
      LOG.warn("Ignoring DR progress regression for container {} epoch {} " +
              "from durable BCSID {} to {}", decoded.getContainerID(),
          decoded.getAssignmentEpoch(),
          existing.getDurableBlockCommitSequenceId(),
          decoded.getDurableBlockCommitSequenceId());
      return;
    }

    SCMDRProgressCheckpoint updated =
        decoded.preserveDurableStatusFrom(existing);
    transactionBuffer.addToBuffer(progressTable, containerID, updated);
    stateMap.putProgressCheckpoint(containerID, updated);
    LOG.debug("Stored DR progress checkpoint for container {} epoch {} " +
            "target {} durableBCSID {} sourceBCSID {} status {} " +
            "failureCode {}",
        updated.getContainerID(), updated.getAssignmentEpoch(),
        updated.getTargetDatanodeUuid(),
        updated.getDurableBlockCommitSequenceId(),
        updated.getSourceBlockCommitSequenceId(), updated.getStatus(),
        updated.getFailureCode());
  }

  @Override
  public synchronized void putStaleReplicaCleanup(
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto cleanup)
      throws IOException {
    SCMDRStaleReplicaCleanup decoded =
        SCMDRStaleReplicaCleanup.fromProtobuf(cleanup);
    transactionBuffer.addToBuffer(staleReplicaCleanupTable,
        decoded.getKey(), decoded);
    stateMap.putStaleReplicaCleanup(decoded);
    LOG.debug("Stored stale DR replica cleanup for container {} stale epoch " +
            "{} superseding epoch {} target {} reason {}",
        decoded.getContainerID(), decoded.getStaleAssignmentEpoch(),
        decoded.getSupersedingAssignmentEpoch(),
        decoded.getStaleDatanode().getUuidString(), decoded.getReason());
  }

  @Override
  public synchronized void deleteStaleReplicaCleanup(String cleanupKey)
      throws IOException {
    transactionBuffer.removeFromBuffer(staleReplicaCleanupTable, cleanupKey);
    stateMap.removeStaleReplicaCleanup(cleanupKey);
    LOG.debug("Deleted stale DR replica cleanup {}", cleanupKey);
  }

  @Override
  public synchronized Boolean deleteState(HddsProtos.ContainerID containerIDProto,
      Long expectedEpoch) throws IOException {
    ContainerID containerID = ContainerID.valueOf(containerIDProto.getId());
    SCMDRReplicationAssignment assignment = stateMap.getAssignment(containerID);
    if (assignment != null && assignment.getAssignmentEpoch() != expectedEpoch) {
      return false;
    }

    transactionBuffer.removeFromBuffer(progressTable, containerID);
    transactionBuffer.removeFromBuffer(assignmentTable, containerID);
    stateMap.deleteState(containerID);
    LOG.debug("Deleted DR state for container {} expectedEpoch {} " +
            "assignmentEpoch {} state {}",
        containerID.getId(), expectedEpoch,
        assignment == null ? null : assignment.getAssignmentEpoch(),
        assignment == null ? null : assignment.getState());
    return assignment != null;
  }

  @Override
  public SCMDRReplicationAssignment getAssignment(ContainerID containerID) {
    return stateMap.getAssignment(containerID);
  }

  @Override
  public Collection<SCMDRReplicationAssignment> getAssignments() {
    return stateMap.getAssignments();
  }

  @Override
  public Collection<SCMDRReplicationAssignment> getAssignmentsAfter(
      ContainerID startContainerID, int count) {
    return stateMap.getAssignmentsAfter(startContainerID, count);
  }

  @Override
  public SCMDRProgressCheckpoint getProgressCheckpoint(
      ContainerID containerID) {
    return stateMap.getProgressCheckpoint(containerID);
  }

  @Override
  public Collection<SCMDRProgressCheckpoint> getProgressCheckpoints() {
    return stateMap.getProgressCheckpoints();
  }

  @Override
  public SCMDRStaleReplicaCleanup getStaleReplicaCleanup(String cleanupKey) {
    return stateMap.getStaleReplicaCleanup(cleanupKey);
  }

  @Override
  public Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups() {
    return stateMap.getStaleReplicaCleanups();
  }

  @Override
  public Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups(ContainerID containerID) {
    return stateMap.getStaleReplicaCleanups(containerID);
  }

  @Override
  public synchronized SCMDRProgressState putProgress(SCMDRProgressState progress) {
    SCMDRReplicationAssignment assignment = stateMap.getAssignment(
        ContainerID.valueOf(progress.getContainerID()));
    if (assignment == null ||
        assignment.getAssignmentEpoch() != progress.getAssignmentEpoch() ||
        !assignment.getTargetDn().getUuidString().equals(
            progress.getTargetDatanodeUuid())) {
      return null;
    }
    return stateMap.putProgress(progress);
  }

  @Override
  public SCMDRProgressState getProgress(ContainerID containerID) {
    return stateMap.getProgress(containerID);
  }

  @Override
  public Collection<SCMDRProgressState> getProgressStates() {
    return stateMap.getProgressStates();
  }

  @Override
  public synchronized void putDrReplicaReport(
      SCMDRReplicationManager.DRReplicaReport report) {
    stateMap.putDrReplicaReport(report);
  }

  @Override
  public SCMDRReplicationManager.DRReplicaReport getDrReplicaReport(
      ContainerID containerID, DatanodeDetails datanode) {
    return stateMap.getDrReplicaReport(containerID, datanode);
  }

  @Override
  public Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports() {
    return stateMap.getDrReplicaReports();
  }

  @Override
  public Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports(ContainerID containerID) {
    return stateMap.getDrReplicaReports(containerID);
  }

  @Override
  public synchronized void removeDrReplicaReport(ContainerID containerID,
      DatanodeDetails datanode) {
    stateMap.removeDrReplicaReport(containerID, datanode);
  }

  @Override
  public synchronized void reinitialize(
      Table<ContainerID, SCMDRReplicationAssignment> newAssignmentTable,
      Table<ContainerID, SCMDRProgressCheckpoint> newProgressTable,
      Table<String, SCMDRStaleReplicaCleanup> newStaleReplicaCleanupTable)
      throws IOException {
    this.assignmentTable = newAssignmentTable;
    this.progressTable = newProgressTable;
    this.staleReplicaCleanupTable = newStaleReplicaCleanupTable;
    stateMap.clear();
    loadFromTables();
  }

  private void loadFromTables() throws IOException {
    try (Table.KeyValueIterator<ContainerID, SCMDRReplicationAssignment> iterator = assignmentTable.iterator()) {
      while (iterator.hasNext()) {
        Table.KeyValue<ContainerID, SCMDRReplicationAssignment> entry =
            iterator.next();
        stateMap.putAssignment(entry.getKey(), entry.getValue());
      }
    }

    try (Table.KeyValueIterator<ContainerID, SCMDRProgressCheckpoint> iterator = progressTable.iterator()) {
      while (iterator.hasNext()) {
        Table.KeyValue<ContainerID, SCMDRProgressCheckpoint> entry =
            iterator.next();
        SCMDRReplicationAssignment assignment =
            stateMap.getAssignment(entry.getKey());
        SCMDRProgressCheckpoint checkpoint = entry.getValue();
        if (assignment != null && assignment.getAssignmentEpoch() ==
            checkpoint.getAssignmentEpoch()) {
          stateMap.putProgressCheckpoint(entry.getKey(), checkpoint);
        } else {
          LOG.debug("Ignoring orphan DR progress checkpoint for container {} " +
              "epoch {}", checkpoint.getContainerID(),
              checkpoint.getAssignmentEpoch());
        }
      }
    }

    try (Table.KeyValueIterator<String, SCMDRStaleReplicaCleanup> iterator = staleReplicaCleanupTable.iterator()) {
      while (iterator.hasNext()) {
        Table.KeyValue<String, SCMDRStaleReplicaCleanup> entry =
            iterator.next();
        stateMap.putStaleReplicaCleanup(entry.getValue());
      }
    }
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  /**
   * Builder for the Ratis-backed DR state manager.
   */
  public static class Builder {
    private Table<ContainerID, SCMDRReplicationAssignment> assignmentTable;
    private Table<ContainerID, SCMDRProgressCheckpoint> progressTable;
    private Table<String, SCMDRStaleReplicaCleanup> staleReplicaCleanupTable;
    private DBTransactionBuffer transactionBuffer;
    private SCMRatisServer ratisServer;

    public Builder setAssignmentTable(
        Table<ContainerID, SCMDRReplicationAssignment> table) {
      this.assignmentTable = table;
      return this;
    }

    public Builder setProgressTable(
        Table<ContainerID, SCMDRProgressCheckpoint> table) {
      this.progressTable = table;
      return this;
    }

    public Builder setStaleReplicaCleanupTable(
        Table<String, SCMDRStaleReplicaCleanup> table) {
      this.staleReplicaCleanupTable = table;
      return this;
    }

    public Builder setSCMDBTransactionBuffer(DBTransactionBuffer buffer) {
      this.transactionBuffer = buffer;
      return this;
    }

    public Builder setRatisServer(SCMRatisServer scmRatisServer) {
      this.ratisServer = scmRatisServer;
      return this;
    }

    public SCMDRStateManager build() throws IOException {
      Objects.requireNonNull(assignmentTable, "assignmentTable");
      Objects.requireNonNull(progressTable, "progressTable");
      Objects.requireNonNull(staleReplicaCleanupTable, "staleReplicaCleanupTable");
      Objects.requireNonNull(transactionBuffer, "transactionBuffer");

      SCMDRStateManager impl = new SCMDRStateManagerImpl(assignmentTable,
          progressTable, staleReplicaCleanupTable, transactionBuffer);
      return ratisServer.getProxyHandler(new SCMDRStateManagerInvoker(impl, ratisServer));
    }
  }
}
