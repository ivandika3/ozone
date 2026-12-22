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

import java.io.File;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment.State;
import org.apache.hadoop.hdds.scm.ha.SCMHAManager;
import org.apache.hadoop.hdds.scm.ha.SCMHAManagerStub;
import org.apache.hadoop.hdds.scm.metadata.SCMDBDefinition;
import org.apache.hadoop.hdds.utils.db.DBStore;
import org.apache.hadoop.ozone.container.common.SCMTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestSCMDRStateManager {
  private DBStore dbStore;
  private SCMHAManager scmhaManager;
  private SCMDRStateManager stateManager;

  @BeforeEach
  void setup(@TempDir File testDir) throws Exception {
    OzoneConfiguration conf = SCMTestUtils.getConf(testDir);
    dbStore = DBStoreBuilderHolder.create(conf);
    scmhaManager = SCMHAManagerStub.getInstance(true, dbStore);
    stateManager = SCMDRStateManagerImpl.newBuilder()
        .setAssignmentTable(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore))
        .setProgressTable(SCMDBDefinition.DR_PROGRESS.getTable(dbStore))
        .setStaleReplicaCleanupTable(
            SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore))
        .setSCMDBTransactionBuffer(scmhaManager.asSCMHADBTransactionBuffer())
        .setRatisServer(scmhaManager.getRatisServer())
        .build();
  }

  @AfterEach
  void cleanup() throws Exception {
    if (scmhaManager != null) {
      scmhaManager.close();
    }
    if (dbStore != null) {
      dbStore.close();
    }
  }

  @Test
  void replicatedPutMethodsUseExpectedReturnTypes() throws Exception {
    assertThat(SCMDRStateManager.class.getMethod("putAssignmentIfAbsent",
        SCMDRProtocol.SCMDRReplicationAssignmentProto.class)
        .getReturnType()).isEqualTo(
            SCMDRProtocol.SCMDRReplicationAssignmentProto.class);
    assertThat(SCMDRStateManager.class.getMethod("putProgressCheckpoint",
        SCMDRProtocol.SCMDRProgressCheckpointProto.class)
        .getReturnType()).isEqualTo(Void.TYPE);
    assertThat(SCMDRStateManager.class.getMethod("deleteState",
        HddsProtos.ContainerID.class, Long.class)
        .getReturnType()).isEqualTo(Boolean.class);
  }

  @Test
  void compoundStateMutationsAreSynchronized() throws Exception {
    assertThat(Modifier.isSynchronized(SCMDRStateManagerImpl.class.getMethod(
        "reassignAssignment", HddsProtos.ContainerID.class, Long.class,
        SCMDRProtocol.SCMDRReplicationAssignmentProto.class,
        SCMDRProtocol.SCMDRStaleReplicaCleanupProto.class)
        .getModifiers())).isTrue();
    assertThat(Modifier.isSynchronized(SCMDRStateManagerImpl.class.getMethod(
        "putStaleReplicaCleanup",
        SCMDRProtocol.SCMDRStaleReplicaCleanupProto.class)
        .getModifiers())).isTrue();
    assertThat(Modifier.isSynchronized(SCMDRStateManagerImpl.class.getMethod(
        "deleteStaleReplicaCleanup", String.class)
        .getModifiers())).isTrue();
  }

  @Test
  void persistsAndLoadsAssignmentsFromDedicatedTable() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);

    putAssignmentIfAbsent(assignment);
    scmhaManager.asSCMHADBTransactionBuffer().flush();
    SCMDRReplicationAssignment inMemory =
        stateManager.getAssignment(ContainerID.valueOf(42L));

    assertThat(inMemory.getAssignmentEpoch()).isEqualTo(8L);
    assertThat(inMemory.getState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
    assertThat(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore)
        .get(ContainerID.valueOf(42L)).getAssignmentEpoch()).isEqualTo(8L);

    SCMDRStateManager reloaded = SCMDRStateManagerImpl.newBuilder()
        .setAssignmentTable(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore))
        .setProgressTable(SCMDBDefinition.DR_PROGRESS.getTable(dbStore))
        .setStaleReplicaCleanupTable(
            SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore))
        .setSCMDBTransactionBuffer(scmhaManager.asSCMHADBTransactionBuffer())
        .setRatisServer(scmhaManager.getRatisServer())
        .build();

    assertThat(reloaded.getAssignment(ContainerID.valueOf(42L))
        .getAssignmentEpoch()).isEqualTo(8L);
  }

  @Test
  void putAssignmentIfAbsentDoesNotOverwriteExistingAssignment()
      throws Exception {
    SCMDRReplicationAssignment existing = assignment(42L, 9L);
    putAssignmentIfAbsent(existing);
    SCMDRReplicationAssignment candidate = assignment(42L, 10L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.putAssignmentIfAbsent(candidate.toProtobuf());

    assertThat(stored).isNull();
    scmhaManager.asSCMHADBTransactionBuffer().flush();
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L))
        .getAssignmentEpoch()).isEqualTo(9L);
    assertThat(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore)
        .get(ContainerID.valueOf(42L)).getAssignmentEpoch()).isEqualTo(9L);
  }

  @Test
  void persistsAndLoadsStaleReplicaCleanup() throws Exception {
    DatanodeDetails staleTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    SCMDRStaleReplicaCleanup cleanup =
        new SCMDRStaleReplicaCleanup(42L, staleTarget, 8L, 9L,
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_RPO_BREACH,
            1_000L, 1_000L, 0L);

    stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    assertThat(stateManager.getStaleReplicaCleanups()).singleElement()
        .satisfies(stored -> {
          assertThat(stored.getContainerID()).isEqualTo(42L);
          assertThat(stored.getStaleDatanode()).isEqualTo(staleTarget);
          assertThat(stored.getStaleAssignmentEpoch()).isEqualTo(8L);
          assertThat(stored.getSupersedingAssignmentEpoch()).isEqualTo(9L);
          assertThat(stored.getReason())
              .isEqualTo(SCMDRStaleReplicaCleanup.Reason.REASSIGNED_RPO_BREACH);
        });
    assertThat(SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore)
        .get(cleanup.getKey())).isNotNull();

    SCMDRStateManager reloaded = SCMDRStateManagerImpl.newBuilder()
        .setAssignmentTable(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore))
        .setProgressTable(SCMDBDefinition.DR_PROGRESS.getTable(dbStore))
        .setStaleReplicaCleanupTable(
            SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore))
        .setSCMDBTransactionBuffer(scmhaManager.asSCMHADBTransactionBuffer())
        .setRatisServer(scmhaManager.getRatisServer())
        .build();

    assertThat(reloaded.getStaleReplicaCleanups()).singleElement()
        .satisfies(stored -> assertThat(stored.getKey())
            .isEqualTo(cleanup.getKey()));
  }

  @Test
  void reassignsAssignmentAndPreservesCheckpointForReadVisibility()
      throws Exception {
    SCMDRReplicationAssignment oldAssignment = assignment(42L, 8L);
    putAssignmentIfAbsent(oldAssignment);
    SCMDRProgressCheckpoint oldCheckpoint = checkpoint(42L, 8L,
        oldAssignment.getTargetDn(), 80L,
        DRContainerReplicationReportProto.Status.STREAMING);
    stateManager.putProgressCheckpoint(oldCheckpoint.toProtobuf());
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationAssignment newAssignment =
        replacementAssignment(oldAssignment, newTarget, 9L);
    SCMDRStaleReplicaCleanup cleanup = cleanup(oldAssignment, 9L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto reassigned =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            newAssignment.toProtobuf(), cleanup.toProtobuf());
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    assertThat(SCMDRReplicationAssignment.fromProtobuf(reassigned)
        .getAssignmentEpoch()).isEqualTo(9L);
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L))
        .getTargetDn()).isEqualTo(newTarget);
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L)))
        .satisfies(checkpoint -> {
          assertThat(checkpoint.getAssignmentEpoch()).isEqualTo(8L);
          assertThat(checkpoint.getTargetDatanodeUuid())
              .isEqualTo(oldAssignment.getTargetDn().getUuidString());
        });
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey()))
        .isNotNull();
    assertThat(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore)
        .get(ContainerID.valueOf(42L)).getAssignmentEpoch()).isEqualTo(9L);
    assertThat(SCMDBDefinition.DR_PROGRESS.getTable(dbStore)
        .get(ContainerID.valueOf(42L))).satisfies(checkpoint -> {
          assertThat(checkpoint.getAssignmentEpoch()).isEqualTo(8L);
          assertThat(checkpoint.getTargetDatanodeUuid())
              .isEqualTo(oldAssignment.getTargetDn().getUuidString());
        });
    assertThat(SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore)
        .get(cleanup.getKey())).isNotNull();
  }

  @Test
  void reassignAssignmentIgnoresReplacementWithoutHigherEpoch()
      throws Exception {
    SCMDRReplicationAssignment oldAssignment = assignment(42L, 8L);
    putAssignmentIfAbsent(oldAssignment);
    SCMDRReplicationAssignment replacement = replacementAssignment(
        oldAssignment, MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2"),
        8L);
    SCMDRStaleReplicaCleanup cleanup =
        new SCMDRStaleReplicaCleanup(42L, oldAssignment.getTargetDn(), 8L, 8L,
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
            2_000L, 2_000L, 0L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), cleanup.toProtobuf());

    assertThat(SCMDRReplicationAssignment.fromProtobuf(stored))
        .isEqualTo(oldAssignment);
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey())).isNull();
  }

  @Test
  void reassignAssignmentIgnoresMismatchedStaleCleanupFence()
      throws Exception {
    SCMDRReplicationAssignment oldAssignment = assignment(42L, 8L);
    putAssignmentIfAbsent(oldAssignment);
    SCMDRReplicationAssignment replacement = replacementAssignment(
        oldAssignment, MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2"),
        9L);
    SCMDRStaleReplicaCleanup cleanup =
        new SCMDRStaleReplicaCleanup(42L, oldAssignment.getTargetDn(), 8L, 10L,
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
            2_000L, 2_000L, 0L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), cleanup.toProtobuf());

    assertThat(SCMDRReplicationAssignment.fromProtobuf(stored))
        .isEqualTo(oldAssignment);
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey())).isNull();
  }

  @Test
  void reassignAssignmentRejectsNonReassignableCurrentState()
      throws Exception {
    SCMDRReplicationAssignment oldAssignment = assignment(42L, 8L);
    putAssignmentIfAbsent(oldAssignment);
    SCMDRProtocol.SCMDRReplicationAssignmentProto closed =
        stateManager.transitionAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
                .SOURCE_CLOSED,
            2_000L, 100L);
    SCMDRProtocol.SCMDRReplicationAssignmentProto promoting =
        stateManager.transitionAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
                .START_PROMOTION,
            2_100L, 0L);
    SCMDRProtocol.SCMDRReplicationAssignmentProto promoted =
        stateManager.transitionAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
                .TARGET_REPLICA_PROMOTED,
            2_200L, 0L);
    assertThat(closed).isNotNull();
    assertThat(promoting).isNotNull();
    SCMDRReplicationAssignment promotedAssignment =
        SCMDRReplicationAssignment.fromProtobuf(promoted);
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationAssignment newAssignment =
        replacementAssignment(promotedAssignment, newTarget, 9L,
            State.PROMOTED);
    SCMDRStaleReplicaCleanup cleanup =
        new SCMDRStaleReplicaCleanup(42L, oldAssignment.getTargetDn(), 8L, 9L,
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
            2_000L, 2_000L, 0L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            newAssignment.toProtobuf(), cleanup.toProtobuf());
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(stored);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(8L);
    assertThat(decoded.getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L))
        .getAssignmentEpoch()).isEqualTo(8L);
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey()))
        .isNull();
    assertThat(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore)
        .get(ContainerID.valueOf(42L)).getAssignmentEpoch()).isEqualTo(8L);
    assertThat(SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore)
        .get(cleanup.getKey())).isNull();
  }

  @Test
  void reassignsPromotingAssignmentAsClosedCatchingUp() throws Exception {
    SCMDRReplicationAssignment current =
        assignment(42L, 8L, State.PROMOTING);
    putAssignmentIfAbsent(current);
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationAssignment replacement = replacementAssignment(current,
        newTarget, 9L, State.CLOSED_CATCHING_UP);
    SCMDRStaleReplicaCleanup cleanup = cleanup(current, 9L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), cleanup.toProtobuf());

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(stored);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(decoded.getState()).isEqualTo(State.CLOSED_CATCHING_UP);
    assertThat(decoded.getTargetDn()).isEqualTo(newTarget);
  }

  @Test
  void reassignsFallbackAssignmentWithoutChangingState() throws Exception {
    SCMDRReplicationAssignment current =
        assignment(42L, 8L, State.FALLBACK_COPY_PENDING);
    putAssignmentIfAbsent(current);
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationAssignment replacement = replacementAssignment(current,
        newTarget, 9L, State.FALLBACK_COPY_PENDING);
    SCMDRStaleReplicaCleanup cleanup = cleanup(current, 9L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), cleanup.toProtobuf());

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(stored);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(decoded.getState()).isEqualTo(State.FALLBACK_COPY_PENDING);
    assertThat(decoded.getTargetDn()).isEqualTo(newTarget);
  }

  @Test
  void reassignsAssignmentToDifferentTargetDataCenter() throws Exception {
    SCMDRReplicationAssignment current =
        assignment(42L, 8L, State.PROMOTING);
    putAssignmentIfAbsent(current);
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc3/rack1");
    SCMDRReplicationAssignment replacement = replacementAssignment(current,
        newTarget, 9L, State.CLOSED_CATCHING_UP).toBuilder()
        .setTargetDataCenter("dc3")
        .build();
    SCMDRStaleReplicaCleanup cleanup = cleanup(current, 9L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), cleanup.toProtobuf());

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(stored);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(9L);
    assertThat(decoded.getTargetDn()).isEqualTo(newTarget);
    assertThat(decoded.getTargetDataCenter()).isEqualTo("dc3");
  }

  @Test
  void reassignAssignmentRejectsInvalidReplacementState() throws Exception {
    SCMDRReplicationAssignment current =
        assignment(42L, 8L, State.PROMOTING);
    putAssignmentIfAbsent(current);
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationAssignment replacement = replacementAssignment(current,
        newTarget, 9L, State.PROMOTING);
    SCMDRStaleReplicaCleanup cleanup = cleanup(current, 9L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), cleanup.toProtobuf());

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(stored);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(8L);
    assertThat(decoded.getState()).isEqualTo(State.PROMOTING);
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey())).isNull();
  }

  @Test
  void reassignAssignmentRejectsInvalidReplacementMapping() throws Exception {
    SCMDRReplicationAssignment current =
        assignment(42L, 8L, State.PROMOTING);
    putAssignmentIfAbsent(current);
    DatanodeDetails newTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationAssignment replacement = replacementAssignment(current,
        newTarget, 9L, State.CLOSED_CATCHING_UP);
    SCMDRStaleReplicaCleanup cleanup = cleanup(current, 9L);
    DatanodeDetails otherSource =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack3");

    List<SCMDRReplicationAssignment> invalidReplacements = Arrays.asList(
        replacement.toBuilder().setTargetDn(current.getTargetDn()).build(),
        replacement.toBuilder()
            .setTargetDn(current.getSourceDns().get(0)).build(),
        replacement.toBuilder()
            .setSourceDns(Collections.singletonList(otherSource)).build(),
        replacement.toBuilder()
            .setReassignmentCount(current.getReassignmentCount()).build());
    for (SCMDRReplicationAssignment invalid : invalidReplacements) {
      SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
          stateManager.reassignAssignment(
              HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
              invalid.toProtobuf(), cleanup.toProtobuf());
      assertThat(SCMDRReplicationAssignment.fromProtobuf(stored)
          .getAssignmentEpoch()).isEqualTo(8L);
    }

    DatanodeDetails wrongStaleTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack3");
    SCMDRStaleReplicaCleanup invalidCleanup =
        new SCMDRStaleReplicaCleanup(42L, wrongStaleTarget, 8L, 9L,
            SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
            2_000L, 2_000L, 0L);
    SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
        stateManager.reassignAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            replacement.toProtobuf(), invalidCleanup.toProtobuf());

    assertThat(SCMDRReplicationAssignment.fromProtobuf(stored)
        .getAssignmentEpoch()).isEqualTo(8L);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void validatesAndPersistsAssignmentTransitions() throws Exception {
    putAssignmentIfAbsent(assignment(42L, 8L));

    SCMDRProtocol.SCMDRReplicationAssignmentProto closed =
        stateManager.transitionAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.SOURCE_CLOSED,
            10_000L, 77L);

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(closed);
    assertThat(decoded.getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    assertThat(decoded.getSourceBlockCommitSequenceId()).isEqualTo(77L);
    assertThat(decoded.getStateEnterTime()).isEqualTo(10_000L);
    assertThat(decoded.getPreviousState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);

    SCMDRProtocol.SCMDRReplicationAssignmentProto unchanged =
        stateManager.transitionAssignment(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
        SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
            .TARGET_REPLICA_PROMOTED,
        11_000L, 0L);
    assertThat(SCMDRReplicationAssignment.fromProtobuf(unchanged).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
  }

  @Test
  void validatesAndPersistsFallbackTransitions() throws Exception {
    putAssignmentIfAbsent(assignment(42L, 8L));

    SCMDRProtocol.SCMDRReplicationAssignmentProto copyPending =
        stateManager.transitionAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.FALLBACK_REQUIRED,
            10_000L, 77L);

    SCMDRReplicationAssignment decoded =
        SCMDRReplicationAssignment.fromProtobuf(copyPending);
    assertThat(decoded.getState())
        .isEqualTo(SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(decoded.getSourceBlockCommitSequenceId()).isEqualTo(77L);
    assertThat(decoded.getStateEnterTime()).isEqualTo(10_000L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto converged =
        stateManager.transitionAssignment(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
        SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
            .TARGET_REPLICA_PROMOTED,
        11_000L, 0L);
    assertThat(SCMDRReplicationAssignment.fromProtobuf(converged).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);

    assertThat(decoded.getPreviousState())
        .isEqualTo(SCMDRReplicationAssignment.State.OPEN);
  }

  @Test
  void promotingAssignmentDoesNotFallBack() throws Exception {
    putAssignmentIfAbsent(assignment(42L, 8L));
    stateManager.transitionAssignment(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
        SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.SOURCE_CLOSED,
        10_000L, 77L);
    stateManager.transitionAssignment(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
        SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.START_PROMOTION,
        11_000L, 0L);

    SCMDRProtocol.SCMDRReplicationAssignmentProto unchanged =
        stateManager.transitionAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event
                .FALLBACK_REQUIRED,
            12_000L, 0L);

    assertThat(SCMDRReplicationAssignment.fromProtobuf(unchanged).getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
  }

  @Test
  void persistsOnlyMatchingMonotonicProgress() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);
    putAssignmentIfAbsent(assignment);
    SCMDRProgressCheckpoint checkpoint =
        checkpoint(42L, 8L, assignment.getTargetDn(), 80L,
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED);

    stateManager.putProgressCheckpoint(checkpoint.toProtobuf());

    SCMDRProgressCheckpoint lower = checkpoint(42L, 8L,
        assignment.getTargetDn(), 70L,
        DRContainerReplicationReportProto.Status.NO_NEW_DELTAS);
    stateManager.putProgressCheckpoint(lower.toProtobuf());
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L))
        .getDurableBlockCommitSequenceId()).isEqualTo(80L);
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L))
        .getStatus()).isEqualTo(SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED);

    SCMDRProgressCheckpoint wrongEpoch = checkpoint(42L, 9L,
        assignment.getTargetDn(), 90L,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED);
    stateManager.putProgressCheckpoint(wrongEpoch.toProtobuf());
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L))
        .getDurableBlockCommitSequenceId()).isEqualTo(80L);
  }

  @Test
  void ignoresProgressCheckpointFromNonTargetDatanode() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);
    putAssignmentIfAbsent(assignment);
    DatanodeDetails otherTarget =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");

    stateManager.putProgressCheckpoint(checkpoint(42L, 8L,
        otherTarget, 80L,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED)
        .toProtobuf());

    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L)))
        .isNull();
  }

  @Test
  void deletesAssignmentAndProgressTogether() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);
    putAssignmentIfAbsent(assignment);
    stateManager.putProgressCheckpoint(checkpoint(42L, 8L,
        assignment.getTargetDn(), 80L,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED)
        .toProtobuf());
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    assertThat(stateManager.deleteState(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L)).isTrue();
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L))).isNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L)))
        .isNull();
    assertThat(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore)
        .get(ContainerID.valueOf(42L))).isNull();
    assertThat(SCMDBDefinition.DR_PROGRESS.getTable(dbStore)
        .get(ContainerID.valueOf(42L))).isNull();
  }

  @Test
  void abandonsAssignmentAndPersistsCleanupAtomically() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);
    putAssignmentIfAbsent(assignment);
    stateManager.putProgressCheckpoint(checkpoint(42L, 8L,
        assignment.getTargetDn(), 80L,
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED)
        .toProtobuf());
    SCMDRProgressState progress = SCMDRProgressState.fromReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(42L)
            .setSource(assignment.getSourceDns().get(0).getProtoBufMessage())
            .setTarget(assignment.getTargetDn().getProtoBufMessage())
            .setAssignmentEpoch(8L)
            .setDurableBlockCommitSequenceId(80L)
            .setSourceBlockCommitSequenceId(100L)
            .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
            .build(), 0L);
    stateManager.putProgress(progress);
    stateManager.putDrReplicaReport(new SCMDRReplicationManager.DRReplicaReport(
        42L, assignment.getTargetDn(), 80L, 80L,
        ContainerReplicaProto.State.CLOSED, 8L, 1_000L,
        SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET));
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(
        42L, assignment.getTargetDn(), 8L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        2_000L, 2_000L, 0L, "Normal replication satisfies target DC coverage");

    SCMDRProtocol.SCMDRStaleReplicaCleanupProto stored =
        stateManager.abandonAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            cleanup.toProtobuf());
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    assertThat(SCMDRStaleReplicaCleanup.fromProtobuf(stored))
        .usingRecursiveComparison().isEqualTo(cleanup);
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L))).isNull();
    assertThat(stateManager.getProgressCheckpoint(ContainerID.valueOf(42L)))
        .isNull();
    assertThat(stateManager.getProgress(ContainerID.valueOf(42L))).isNull();
    assertThat(stateManager.getDrReplicaReports()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey()))
        .isNotNull();
    assertThat(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore)
        .get(ContainerID.valueOf(42L))).isNull();
    assertThat(SCMDBDefinition.DR_PROGRESS.getTable(dbStore)
        .get(ContainerID.valueOf(42L))).isNull();
    assertThat(SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore)
        .get(cleanup.getKey())).usingRecursiveComparison().isEqualTo(cleanup);
    assertThat(cleanup.withLastCommandTime(3_000L).getMessage()).isEqualTo(cleanup.getMessage());
    assertThat(SCMDRStaleReplicaCleanup.fromProtobuf(stored.toBuilder().clearMessage().build()).getMessage()).isEmpty();
  }

  @Test
  void abandonIsFencedByAssignmentEpoch() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 9L);
    putAssignmentIfAbsent(assignment);
    SCMDRStaleReplicaCleanup staleCleanup = new SCMDRStaleReplicaCleanup(
        42L, assignment.getTargetDn(), 8L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        2_000L, 2_000L, 0L);

    SCMDRProtocol.SCMDRStaleReplicaCleanupProto stored =
        stateManager.abandonAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            staleCleanup.toProtobuf());

    assertThat(stored).isNull();
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L)))
        .isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void promotedAssignmentCannotBeAbandoned() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L)
        .withState(State.PROMOTED, 1_500L);
    putAssignmentIfAbsent(assignment);
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(
        42L, assignment.getTargetDn(), 8L, 0L,
        SCMDRStaleReplicaCleanup.Reason.ABANDONED,
        2_000L, 2_000L, 0L);

    SCMDRProtocol.SCMDRStaleReplicaCleanupProto stored =
        stateManager.abandonAssignment(
            HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L,
            cleanup.toProtobuf());

    assertThat(stored).isNull();
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L)))
        .isEqualTo(assignment);
    assertThat(stateManager.getStaleReplicaCleanups()).isEmpty();
  }

  @Test
  void ownsVolatileFeatureFlagBehindStateManagerInterface()
      throws Exception {
    SCMDRStateManager inMemoryStateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails target =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    SCMDRReplicationManager.DRReplicaReport report =
        new SCMDRReplicationManager.DRReplicaReport(42L, target, 7L, 7L,
            ContainerReplicaProto.State.CLOSED, 8L, 1_000L,
            SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET);
    SCMDRProgressState progress = SCMDRProgressState.fromReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(42L)
            .setSource(MockDatanodeDetails.randomDatanodeDetails()
                .getProtoBufMessage())
            .setTarget(target.getProtoBufMessage())
            .setAssignmentEpoch(8L)
            .setDurableBlockCommitSequenceId(7L)
            .setSourceBlockCommitSequenceId(10L)
            .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
            .build(), 0L);

    SCMDRReplicationAssignment assignment = assignment(42L, 8L).toBuilder()
        .setTargetDn(target)
        .build();
    assertThat(inMemoryStateManager.putAssignmentIfAbsent(
        assignment.toProtobuf())).isNotNull();
    inMemoryStateManager.putProgress(progress);
    inMemoryStateManager.putDrReplicaReport(report);

    assertThat(inMemoryStateManager.getProgress(ContainerID.valueOf(42L)))
        .isSameAs(progress);
    assertThat(inMemoryStateManager.getDrReplicaReport(
        ContainerID.valueOf(42L), target)).isSameAs(report);
    assertThat(inMemoryStateManager.getDrReplicaReports())
        .containsExactly(report);

    inMemoryStateManager.deleteState(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L);

    assertThat(inMemoryStateManager.getProgress(ContainerID.valueOf(42L)))
        .isNull();
    assertThat(inMemoryStateManager.getDrReplicaReports()).isEmpty();
  }

  @Test
  void rejectsProgressWithoutMatchingAssignment() throws Exception {
    SCMDRStateManager inMemoryStateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);
    SCMDRProgressState matching = progress(assignment, 8L,
        assignment.getTargetDn());
    SCMDRProgressState wrongEpoch = progress(assignment, 9L,
        assignment.getTargetDn());
    SCMDRProgressState wrongTarget = progress(assignment, 8L,
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2"));

    assertThat(inMemoryStateManager.putProgress(matching)).isNull();
    assertThat(inMemoryStateManager.putAssignmentIfAbsent(
        assignment.toProtobuf())).isNotNull();
    assertThat(inMemoryStateManager.putProgress(wrongEpoch)).isNull();
    assertThat(inMemoryStateManager.putProgress(wrongTarget)).isNull();
    assertThat(inMemoryStateManager.putProgress(matching)).isSameAs(matching);

    assertThat(inMemoryStateManager.deleteState(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 8L)).isTrue();
    assertThat(inMemoryStateManager.putProgress(matching)).isNull();
    assertThat(inMemoryStateManager.getProgress(ContainerID.valueOf(42L)))
        .isNull();
  }

  @Test
  void deleteStateReportsEpochMismatch() throws Exception {
    SCMDRReplicationAssignment assignment = assignment(42L, 8L);
    putAssignmentIfAbsent(assignment);

    assertThat(stateManager.deleteState(
        HddsProtos.ContainerID.newBuilder().setId(42L).build(), 7L)).isFalse();
    assertThat(stateManager.getAssignment(ContainerID.valueOf(42L)))
        .isEqualTo(assignment);
  }

  @Test
  void ignoresOlderDrReplicaReportEpochForSameReplica() {
    SCMDRStateManager inMemoryStateManager =
        SCMDRStateManagerTestUtil.newInMemoryStateManager();
    DatanodeDetails target =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    SCMDRReplicationManager.DRReplicaReport newer =
        new SCMDRReplicationManager.DRReplicaReport(42L, target, 9L, 9L,
            ContainerReplicaProto.State.CLOSED, 8L, 1_000L,
            SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET);
    SCMDRReplicationManager.DRReplicaReport older =
        new SCMDRReplicationManager.DRReplicaReport(42L, target, 7L, 7L,
            ContainerReplicaProto.State.CLOSED, 7L, 2_000L,
            SCMDRReplicationManager.DRReplicaDiagnostic.STALE_OLD_ASSIGNMENT);

    inMemoryStateManager.putDrReplicaReport(newer);
    inMemoryStateManager.putDrReplicaReport(older);

    assertThat(inMemoryStateManager.getDrReplicaReport(
        ContainerID.valueOf(42L), target)).isSameAs(newer);
  }

  @Test
  void getsDrReplicaReportsForOnlyTheRequestedContainer() {
    DatanodeDetails target = MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    DatanodeDetails otherTarget = MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack2");
    SCMDRReplicationManager.DRReplicaReport report =
        new SCMDRReplicationManager.DRReplicaReport(1L, target, 7L, 7L,
            ContainerReplicaProto.State.OPEN, 8L, 1_000L,
            SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET);
    SCMDRReplicationManager.DRReplicaReport otherReport =
        new SCMDRReplicationManager.DRReplicaReport(1L, otherTarget, 7L, 7L,
            ContainerReplicaProto.State.OPEN, 7L, 1_000L,
            SCMDRReplicationManager.DRReplicaDiagnostic.STALE_OLD_ASSIGNMENT);
    stateManager.putDrReplicaReport(report);
    stateManager.putDrReplicaReport(otherReport);
    for (long containerID : new long[] {10L, 100L, Long.MAX_VALUE}) {
      stateManager.putDrReplicaReport(new SCMDRReplicationManager.DRReplicaReport(containerID, target, 7L, 7L,
          ContainerReplicaProto.State.OPEN, 8L, 1_000L,
          SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET));
    }

    Collection<SCMDRReplicationManager.DRReplicaReport> snapshot =
        stateManager.getDrReplicaReports(ContainerID.valueOf(1L));

    assertThat(snapshot).containsExactlyInAnyOrder(report, otherReport);
    assertThat(stateManager.getDrReplicaReports(ContainerID.valueOf(2L))).isEmpty();
    assertThat(stateManager.getDrReplicaReports(ContainerID.valueOf(Long.MAX_VALUE)))
        .singleElement().satisfies(stored -> assertThat(stored.getContainerID()).isEqualTo(Long.MAX_VALUE));
    stateManager.removeDrReplicaReport(ContainerID.valueOf(1L), target);
    assertThat(stateManager.getDrReplicaReports(ContainerID.valueOf(1L))).containsExactly(otherReport);
    assertThat(snapshot).containsExactlyInAnyOrder(report, otherReport);
    assertThat(stateManager.getDrReplicaReports()).hasSize(4);
  }

  @Test
  void getsStaleReplicaCleanupsForOnlyTheRequestedContainer() throws Exception {
    DatanodeDetails target = MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(1L, target, 7L, 9L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, 1_000L, 1_000L, 0L);
    SCMDRStaleReplicaCleanup otherEpoch = new SCMDRStaleReplicaCleanup(1L, target, 8L, 9L,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, 1_000L, 1_000L, 0L);
    stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
    stateManager.putStaleReplicaCleanup(otherEpoch.toProtobuf());
    for (long containerID : new long[] {10L, 100L, Long.MAX_VALUE}) {
      stateManager.putStaleReplicaCleanup(new SCMDRStaleReplicaCleanup(containerID, target, 7L, 9L,
          SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, 1_000L, 1_000L, 0L).toProtobuf());
    }

    Collection<SCMDRStaleReplicaCleanup> snapshot =
        stateManager.getStaleReplicaCleanups(ContainerID.valueOf(1L));

    assertThat(snapshot).extracting(SCMDRStaleReplicaCleanup::getKey)
        .containsExactlyInAnyOrder(cleanup.getKey(), otherEpoch.getKey());
    assertThat(stateManager.getStaleReplicaCleanups(ContainerID.valueOf(2L))).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups(ContainerID.valueOf(Long.MAX_VALUE)))
        .singleElement().satisfies(stored -> assertThat(stored.getContainerID()).isEqualTo(Long.MAX_VALUE));
    stateManager.putStaleReplicaCleanup(cleanup.withLastCommandTime(2_000L).toProtobuf());
    assertThat(stateManager.getStaleReplicaCleanup(cleanup.getKey()).getLastCommandTime()).isEqualTo(2_000L);
    assertThat(snapshot).allSatisfy(stored -> assertThat(stored.getLastCommandTime()).isZero());
    stateManager.deleteStaleReplicaCleanup(cleanup.getKey());
    assertThat(stateManager.getStaleReplicaCleanups(ContainerID.valueOf(1L)))
        .singleElement().satisfies(stored -> assertThat(stored.getKey()).isEqualTo(otherEpoch.getKey()));
    assertThat(stateManager.getStaleReplicaCleanups()).hasSize(4);
  }

  @Test
  void reinitializeClearsScopedReplicaReportsAndReloadsScopedCleanup() throws Exception {
    SCMDRStaleReplicaCleanup cleanup = cleanup(assignment(42L, 8L), 9L);
    SCMDRStaleReplicaCleanup otherCleanup = cleanup(assignment(420L, 8L), 9L);
    stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
    stateManager.putStaleReplicaCleanup(otherCleanup.toProtobuf());
    stateManager.putDrReplicaReport(new SCMDRReplicationManager.DRReplicaReport(42L,
        cleanup.getStaleDatanode(), 7L, 7L, ContainerReplicaProto.State.OPEN, 8L, 1_000L,
        SCMDRReplicationManager.DRReplicaDiagnostic.STALE_NO_ASSIGNMENT));
    scmhaManager.asSCMHADBTransactionBuffer().flush();

    stateManager.reinitialize(SCMDBDefinition.DR_ASSIGNMENTS.getTable(dbStore),
        SCMDBDefinition.DR_PROGRESS.getTable(dbStore),
        SCMDBDefinition.DR_STALE_REPLICA_CLEANUPS.getTable(dbStore));

    assertThat(stateManager.getDrReplicaReports(ContainerID.valueOf(42L))).isEmpty();
    assertThat(stateManager.getDrReplicaReports()).isEmpty();
    assertThat(stateManager.getStaleReplicaCleanups(ContainerID.valueOf(42L)))
        .singleElement().satisfies(stored -> assertThat(stored.getKey()).isEqualTo(cleanup.getKey()));
    assertThat(stateManager.getStaleReplicaCleanups()).hasSize(2);
  }

  private static SCMDRReplicationAssignment assignment(long containerID,
      long epoch) {
    DatanodeDetails sourceOne =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack1");
    DatanodeDetails sourceTwo =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack2");
    DatanodeDetails target =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(epoch)
        .setSourceDns(Arrays.asList(sourceOne, sourceTwo))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(0L)
        .setState(State.OPEN)
        .setCreatedTime(1_000L)
        .setStateEnterTime(1_000L)
        .setPreviousState(State.OPEN)
        .setPreviousStateEnterTime(1_000L)
        .setUpdatedTime(1_000L)
        .build();

  }

  private static SCMDRReplicationAssignment replacementAssignment(
      SCMDRReplicationAssignment oldAssignment, DatanodeDetails newTarget,
      long newEpoch) {
    return replacementAssignment(oldAssignment, newTarget, newEpoch,
        oldAssignment.getState());
  }

  private static SCMDRReplicationAssignment replacementAssignment(
      SCMDRReplicationAssignment oldAssignment, DatanodeDetails newTarget,
      long newEpoch, State newState) {
    return new SCMDRReplicationAssignment.Builder()
        .setContainerID(oldAssignment.getContainerID())
        .setAssignmentEpoch(newEpoch)
        .setSourceDns(oldAssignment.getSourceDns())
        .setTargetDn(newTarget)
        .setSourceDataCenter(oldAssignment.getSourceDataCenter())
        .setTargetDataCenter(oldAssignment.getTargetDataCenter())
        .setSourceBlockCommitSequenceId(
            oldAssignment.getSourceBlockCommitSequenceId())
        .setState(newState)
        .setCreatedTime(2_000L)
        .setStateEnterTime(2_000L)
        .setPreviousState(oldAssignment.getState())
        .setPreviousStateEnterTime(oldAssignment.getStateEnterTime())
        .setUpdatedTime(2_000L)
        .setReassignmentCount(oldAssignment.getReassignmentCount() + 1)
        .build();
  }

  private static SCMDRReplicationAssignment assignment(long containerID,
      long epoch, State state) {
    return assignment(containerID, epoch).toBuilder()
        .setState(state)
        .setPreviousState(state)
        .build();
  }

  private static SCMDRStaleReplicaCleanup cleanup(
      SCMDRReplicationAssignment assignment, long supersedingEpoch) {
    return new SCMDRStaleReplicaCleanup(assignment.getContainerID(),
        assignment.getTargetDn(), assignment.getAssignmentEpoch(),
        supersedingEpoch,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE,
        2_000L, 2_000L, 0L);
  }

  private void putAssignmentIfAbsent(SCMDRReplicationAssignment assignment)
      throws Exception {
    assertThat(stateManager.putAssignmentIfAbsent(assignment.toProtobuf()))
        .isNotNull();
  }

  private static SCMDRProgressCheckpoint checkpoint(long containerID,
      long epoch, DatanodeDetails targetDatanodeDetails, long durableBcsId,
      DRContainerReplicationReportProto.Status status) {
    SCMDRProgressState progress = SCMDRProgressState.fromReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(containerID)
            .setSource(MockDatanodeDetails.randomDatanodeDetails()
                .getProtoBufMessage())
            .setTarget(targetDatanodeDetails.getProtoBufMessage())
            .setAssignmentEpoch(epoch)
            .setDurableBlockCommitSequenceId(durableBcsId)
            .setSourceBlockCommitSequenceId(100L)
            .setStatus(status)
            .setFailureCode("DELTA_GAP")
            .setMessage("fallback")
            .build(), 0L);
    return SCMDRProgressCheckpoint.fromProgress(progress, 2_000L,
        3_000L);
  }

  private static SCMDRProgressState progress(
      SCMDRReplicationAssignment assignment, long epoch,
      DatanodeDetails target) {
    return SCMDRProgressState.fromReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(assignment.getContainerID())
            .setSource(assignment.getSourceDns().get(0).getProtoBufMessage())
            .setTarget(target.getProtoBufMessage())
            .setAssignmentEpoch(epoch)
            .setDurableBlockCommitSequenceId(7L)
            .setSourceBlockCommitSequenceId(10L)
            .setReportTime(1_000L)
            .setStatus(DRContainerReplicationReportProto.Status.STREAMING)
            .build(), 0L);
  }

  private static final class DBStoreBuilderHolder {
    static DBStore create(OzoneConfiguration conf) throws Exception {
      return org.apache.hadoop.hdds.utils.db.DBStoreBuilder.createDBStore(
          conf, SCMDBDefinition.get());
    }
  }
}
