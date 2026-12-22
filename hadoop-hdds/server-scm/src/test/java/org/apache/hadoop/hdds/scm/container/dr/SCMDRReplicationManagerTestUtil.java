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
import java.util.Collections;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.ozone.test.HddsWhiteboxTestUtils;

/**
 * Test-only helpers for preparing and inspecting SCM DR manager state without
 * exposing those hooks on the production manager API.
 */
public final class SCMDRReplicationManagerTestUtil {

  private SCMDRReplicationManagerTestUtil() {
  }

  public static void recordAssignment(SCMDRReplicationManager manager,
      SCMDRReplicationAssignment assignment) {
    try {
      SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
          stateManager(manager).putAssignmentIfAbsent(assignment.toProtobuf());
      if (stored == null) {
        throw new AssertionError("Assignment already exists for container " +
            assignment.getContainerID());
      }
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  public static SCMDRProgressState getProgress(
      SCMDRReplicationManager manager, long containerID) {
    return stateManager(manager).getProgress(ContainerID.valueOf(containerID));
  }

  public static SCMDRReport getReport(SCMDRReplicationManager manager,
      int topN, long nowMillis) {
    return manager.getReport(topN, Integer.MAX_VALUE, SCMDRReport.SAMPLE_LIMIT,
        nowMillis, SCMDRReplicationManager.ReportFilter.ACTIVE,
        Collections.emptySet());
  }

  public static long getRpoLagMillis(SCMDRReplicationManager manager,
      long containerID, long nowMillis) {
    SCMDRReport report = manager.getReport(Integer.MAX_VALUE, Integer.MAX_VALUE,
        Integer.MAX_VALUE, nowMillis,
        SCMDRReplicationManager.ReportFilter.ALL, Collections.emptySet());
    return report.getTopLaggingContainers().stream()
        .filter(entry -> entry.getContainerID() == containerID)
        .findFirst()
        .map(SCMDRReport.Entry::getRpoLagMillis)
        .orElse(0L);
  }

  public static SCMDRReplicationManager.RPOState getRpoState(
      SCMDRReplicationManager manager, long containerID, long nowMillis) {
    SCMDRReport report = manager.getReport(Integer.MAX_VALUE, Integer.MAX_VALUE,
        Integer.MAX_VALUE, nowMillis,
        SCMDRReplicationManager.ReportFilter.ALL, Collections.emptySet());
    return report.getTopLaggingContainers().stream()
        .filter(entry -> entry.getContainerID() == containerID)
        .findFirst()
        .map(SCMDRReport.Entry::getRpoState)
        .orElse(SCMDRReplicationManager.RPOState.OK);
  }

  public static void markSourceContainerClosed(SCMDRReplicationManager manager,
      long containerID, long finalBcsId) {
    transitionAssignment(manager, containerID,
        SCMDRReplicationAssignment.Event.SOURCE_CLOSED, finalBcsId);
  }

  public static boolean isReadyForPromotion(SCMDRReplicationManager manager,
      long containerID) {
    SCMDRReplicationAssignment assignment = stateManager(manager)
        .getAssignment(ContainerID.valueOf(containerID));
    if (assignment == null ||
        assignment.getState() !=
            SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP) {
      return false;
    }
    SCMDRProgressState progress = stateManager(manager)
        .getProgress(ContainerID.valueOf(containerID));
    long durableBcsId = progress == null ? 0L :
        progress.getDurableBlockCommitSequenceId();
    return durableBcsId >= assignment.getSourceBlockCommitSequenceId();
  }

  public static void markPromotionInProgress(SCMDRReplicationManager manager,
      long containerID) {
    transitionAssignment(manager, containerID,
        SCMDRReplicationAssignment.Event.START_PROMOTION, 0L);
  }

  public static void markPromoted(SCMDRReplicationManager manager,
      long containerID) {
    transitionAssignment(manager, containerID,
        SCMDRReplicationAssignment.Event.TARGET_REPLICA_PROMOTED, 0L);
  }

  public static SCMDRReplicationManager.DRReplicaReport getDrReplicaReport(
      SCMDRReplicationManager manager, long containerID) {
    return stateManager(manager).getDrReplicaReports().stream()
        .filter(report -> report.getContainerID() == containerID)
        .map(report -> withCurrentDiagnostic(manager, report))
        .sorted((left, right) -> Boolean.compare(
            right.getDiagnostic() ==
                SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET,
            left.getDiagnostic() ==
                SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET))
        .findFirst()
        .orElse(null);
  }

  public static Collection<SCMDRReplicationManager.DRReplicaReport>
      getDrReplicaReports(SCMDRReplicationManager manager) {
    return stateManager(manager).getDrReplicaReports().stream()
        .map(report -> withCurrentDiagnostic(manager, report))
        .collect(java.util.stream.Collectors.toList());
  }

  public static Collection<SCMDRReplicationManager.DRReplicaReport>
      getStaleDrReplicaReports(SCMDRReplicationManager manager) {
    return manager.getReport(Integer.MAX_VALUE, Integer.MAX_VALUE,
        Integer.MAX_VALUE, 0L,
        SCMDRReplicationManager.ReportFilter.ALL, Collections.emptySet())
        .getStaleDrReplicas();
  }

  private static SCMDRReplicationManager.DRReplicaReport withCurrentDiagnostic(
      SCMDRReplicationManager manager,
      SCMDRReplicationManager.DRReplicaReport report) {
    SCMDRReplicationAssignment assignment = stateManager(manager)
        .getAssignment(ContainerID.valueOf(report.getContainerID()));
    SCMDRReplicationManager.DRReplicaDiagnostic diagnostic =
        diagnosticForDrReplicaReport(report.getDatanode(), assignment,
            report.getAssignmentEpoch());
    return new SCMDRReplicationManager.DRReplicaReport(report.getContainerID(),
        report.getDatanode(), report.getSourceBlockCommitSequenceId(),
        report.getDurableBlockCommitSequenceId(), report.getState(),
        report.getAssignmentEpoch(), report.getObservedTime(), diagnostic);
  }

  private static SCMDRReplicationManager.DRReplicaDiagnostic
      diagnosticForDrReplicaReport(DatanodeDetails datanode,
      SCMDRReplicationAssignment assignment, long observedAssignmentEpoch) {
    if (assignment == null) {
      return SCMDRReplicationManager.DRReplicaDiagnostic.STALE_NO_ASSIGNMENT;
    }
    if (observedAssignmentEpoch != assignment.getAssignmentEpoch()) {
      return SCMDRReplicationManager.DRReplicaDiagnostic.STALE_OLD_ASSIGNMENT;
    }
    if (!assignment.getTargetDn().getID().equals(datanode.getID())) {
      return SCMDRReplicationManager.DRReplicaDiagnostic.STALE_NON_TARGET;
    }
    if (assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      return SCMDRReplicationManager.DRReplicaDiagnostic.PROMOTED;
    }
    return SCMDRReplicationManager.DRReplicaDiagnostic.ACTIVE_TARGET;
  }

  private static SCMDRReplicationAssignment transitionAssignment(
      SCMDRReplicationManager manager, long containerID,
      SCMDRReplicationAssignment.Event event, long finalBcsId) {
    SCMDRReplicationAssignment current = stateManager(manager)
        .getAssignment(ContainerID.valueOf(containerID));
    if (current == null) {
      return null;
    }
    try {
      SCMDRProtocol.SCMDRReplicationAssignmentProto updated =
          stateManager(manager).transitionAssignment(
              HddsProtos.ContainerID.newBuilder().setId(containerID).build(),
              current.getAssignmentEpoch(),
              SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.valueOf(
                  event.name()),
              System.currentTimeMillis(), finalBcsId);
      return updated == null ? null :
          SCMDRReplicationAssignment.fromProtobuf(updated);
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  private static SCMDRStateManager stateManager(SCMDRReplicationManager manager) {
    return (SCMDRStateManager) HddsWhiteboxTestUtils.getInternalState(manager, "stateManager");
  }
}
