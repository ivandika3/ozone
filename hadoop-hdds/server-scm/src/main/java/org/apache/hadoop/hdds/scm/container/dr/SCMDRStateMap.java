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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.container.ContainerID;

/**
 * In-memory DR state view owned by {@link SCMDRStateManagerImpl}.
 *
 * <p>Assignments and progress checkpoints are backed by SCM DB tables when the
 * state manager is constructed with tables. Latest progress reports and
 * DR replica reports are runtime observations and intentionally remain
 * memory-only.
 */
class SCMDRStateMap {
  private final ConcurrentNavigableMap<ContainerID,
      SCMDRReplicationAssignment> assignments = new ConcurrentSkipListMap<>();
  private final Map<ContainerID, SCMDRProgressCheckpoint> checkpoints =
      new ConcurrentHashMap<>();
  private final Map<ContainerID, SCMDRProgressState> progress =
      new ConcurrentHashMap<>();
  // Keys group each container's replicas so placement can read its evidence without scanning the cluster.
  private final ConcurrentNavigableMap<String, SCMDRReplicationManager.DRReplicaReport>
      drReplicaReports = new ConcurrentSkipListMap<>();
  private final ConcurrentNavigableMap<String, SCMDRStaleReplicaCleanup> staleReplicaCleanups =
      new ConcurrentSkipListMap<>();

  void putAssignment(ContainerID containerID, SCMDRReplicationAssignment assignment) {
    assignments.put(containerID, assignment);
  }

  SCMDRReplicationAssignment getAssignment(ContainerID containerID) {
    return assignments.get(containerID);
  }

  // TODO(DR): We might want to add another node -> assignments map (similar to NodeStateMap.nodeToContainer)
  //  so if we we don't need to fetch all assignments through getAssignments if we only want to get the assignments
  //  for a particular node
  Collection<SCMDRReplicationAssignment> getAssignments() {
    return Collections.unmodifiableCollection(new ArrayList<>(assignments.values()));
  }

  Collection<SCMDRReplicationAssignment> getAssignmentsAfter(
      ContainerID startContainerID, int count) {
    List<SCMDRReplicationAssignment> result = new ArrayList<>(count);
    for (SCMDRReplicationAssignment assignment :
        assignments.tailMap(startContainerID, false).values()) {
      result.add(assignment);
      if (result.size() == count) {
        break;
      }
    }
    return result;
  }

  void putProgressCheckpoint(ContainerID containerID,
      SCMDRProgressCheckpoint checkpoint) {
    checkpoints.put(containerID, checkpoint);
  }

  SCMDRProgressCheckpoint getProgressCheckpoint(ContainerID containerID) {
    return checkpoints.get(containerID);
  }

  Collection<SCMDRProgressCheckpoint> getProgressCheckpoints() {
    return Collections.unmodifiableCollection(new ArrayList<>(
        checkpoints.values()));
  }

  SCMDRProgressState putProgress(SCMDRProgressState updated) {
    return progress.compute(ContainerID.valueOf(updated.getContainerID()),
        (containerID, existing) -> {
          if (existing != null &&
              updated.getAssignmentEpoch() < existing.getAssignmentEpoch()) {
            return existing;
          }
          if (existing != null &&
              updated.getAssignmentEpoch() == existing.getAssignmentEpoch() &&
              updated.getDurableBlockCommitSequenceId() <
                  existing.getDurableBlockCommitSequenceId()) {
            return existing;
          }
          return updated;
        });
  }

  SCMDRProgressState getProgress(ContainerID containerID) {
    return progress.get(containerID);
  }

  Collection<SCMDRProgressState> getProgressStates() {
    return Collections.unmodifiableCollection(new ArrayList<>(
        progress.values()));
  }

  void putDrReplicaReport(SCMDRReplicationManager.DRReplicaReport report) {
    String reportKey = drReplicaReportKey(
        ContainerID.valueOf(report.getContainerID()), report.getDatanode());
    drReplicaReports.compute(reportKey, (key, existing) -> {
      if (existing != null &&
          report.getAssignmentEpoch() < existing.getAssignmentEpoch()) {
        return existing;
      }
      // BCSID regression is not used to drop a DR report. This cache is
      // primarily replica-existence evidence, while durable progress monotonicity
      // is enforced by the progress map and checkpoint path.
      return report;
    });
  }

  SCMDRReplicationManager.DRReplicaReport getDrReplicaReport(
      ContainerID containerID, DatanodeDetails datanode) {
    return drReplicaReports.get(drReplicaReportKey(containerID, datanode));
  }

  Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports() {
    return Collections.unmodifiableCollection(new ArrayList<>(drReplicaReports.values()));
  }

  Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports(ContainerID containerID) {
    List<SCMDRReplicationManager.DRReplicaReport> reports = new ArrayList<>();
    for (SCMDRReplicationManager.DRReplicaReport report :
        drReplicaReports.tailMap(containerKeyPrefix(containerID), true).values()) {
      if (report.getContainerID() != containerID.getId()) {
        break;
      }
      reports.add(report);
    }
    return Collections.unmodifiableList(reports);
  }

  void removeDrReplicaReport(ContainerID containerID,
      DatanodeDetails datanode) {
    drReplicaReports.remove(drReplicaReportKey(containerID, datanode));
  }

  void putStaleReplicaCleanup(SCMDRStaleReplicaCleanup cleanup) {
    staleReplicaCleanups.put(cleanup.getKey(), cleanup);
  }

  SCMDRStaleReplicaCleanup getStaleReplicaCleanup(String key) {
    return staleReplicaCleanups.get(key);
  }

  Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups() {
    return Collections.unmodifiableCollection(new ArrayList<>(
        staleReplicaCleanups.values()));
  }

  Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups(ContainerID containerID) {
    List<SCMDRStaleReplicaCleanup> cleanups = new ArrayList<>();
    for (SCMDRStaleReplicaCleanup cleanup :
        staleReplicaCleanups.tailMap(containerKeyPrefix(containerID), true).values()) {
      if (cleanup.getContainerID() != containerID.getId()) {
        break;
      }
      cleanups.add(cleanup);
    }
    return Collections.unmodifiableList(cleanups);
  }

  void removeStaleReplicaCleanup(String key) {
    staleReplicaCleanups.remove(key);
  }

  void deleteState(ContainerID containerID) {
    checkpoints.remove(containerID);
    assignments.remove(containerID);
    progress.remove(containerID);
    removeDrReplicaReports(containerID);
  }

  void removeProgress(ContainerID containerID) {
    progress.remove(containerID);
  }

  void removeDrReplicaReports(ContainerID containerID) {
    drReplicaReports.entrySet().removeIf(entry ->
        entry.getValue().getContainerID() == containerID.getId());
  }

  void clear() {
    assignments.clear();
    checkpoints.clear();
    progress.clear();
    drReplicaReports.clear();
    staleReplicaCleanups.clear();
  }

  private static String containerKeyPrefix(ContainerID containerID) {
    return containerID.getId() + "#";
  }

  private static String drReplicaReportKey(
      ContainerID containerID, DatanodeDetails datanode) {
    return containerKeyPrefix(containerID) + datanode.getUuidString();
  }
}
