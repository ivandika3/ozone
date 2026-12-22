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
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;

/**
 * Cluster-wide SCM DR report snapshot.
 */
public class SCMDRReport {
  public static final int SAMPLE_LIMIT = 100;

  private final boolean enabled;
  private final long maxRpoLagMillis;
  private final int warningCount;
  private final int criticalCount;
  private final int protectedOpenContainerCount;
  private final int promotionPendingCount;
  private final int deletionPendingCount;
  private final int openCount;
  private final int closedCatchingUpCount;
  private final int promotingCount;
  private final int promotedCount;
  private final int fallbackCopyPendingCount;
  private final int staleDrReplicaCount;
  private final List<Entry> topLaggingContainers;
  private final List<Entry> warningContainerSample;
  private final List<Entry> criticalContainerSample;
  private final List<SCMDRReplicationManager.DRReplicaReport>
      staleDrReplicas;

  @SuppressWarnings("checkstyle:ParameterNumber")
  public SCMDRReport(boolean enabled, long maxRpoLagMillis, int warningCount,
      int criticalCount, int protectedOpenContainerCount,
      int promotionPendingCount, int deletionPendingCount, int openCount,
      int closedCatchingUpCount, int promotingCount, int promotedCount,
      int fallbackCopyPendingCount, int staleDrReplicaCount,
      List<Entry> topLaggingContainers, List<Entry> warningContainerSample,
      List<Entry> criticalContainerSample,
      List<SCMDRReplicationManager.DRReplicaReport> staleDrReplicas) {
    this.enabled = enabled;
    this.maxRpoLagMillis = maxRpoLagMillis;
    this.warningCount = warningCount;
    this.criticalCount = criticalCount;
    this.protectedOpenContainerCount = protectedOpenContainerCount;
    this.promotionPendingCount = promotionPendingCount;
    this.deletionPendingCount = deletionPendingCount;
    this.openCount = openCount;
    this.closedCatchingUpCount = closedCatchingUpCount;
    this.promotingCount = promotingCount;
    this.promotedCount = promotedCount;
    this.fallbackCopyPendingCount = fallbackCopyPendingCount;
    this.staleDrReplicaCount = staleDrReplicaCount;
    this.topLaggingContainers = Collections.unmodifiableList(
        new ArrayList<>(topLaggingContainers));
    this.warningContainerSample = Collections.unmodifiableList(
        new ArrayList<>(warningContainerSample));
    this.criticalContainerSample = Collections.unmodifiableList(
        new ArrayList<>(criticalContainerSample));
    this.staleDrReplicas = Collections.unmodifiableList(
        new ArrayList<>(staleDrReplicas));
  }

  public boolean isEnabled() {
    return enabled;
  }

  public long getMaxRpoLagMillis() {
    return maxRpoLagMillis;
  }

  public int getWarningCount() {
    return warningCount;
  }

  public int getCriticalCount() {
    return criticalCount;
  }

  public int getProtectedOpenContainerCount() {
    return protectedOpenContainerCount;
  }

  public int getPromotionPendingCount() {
    return promotionPendingCount;
  }

  public int getDeletionPendingCount() {
    return deletionPendingCount;
  }

  public int getOpenCount() {
    return openCount;
  }

  public int getClosedCatchingUpCount() {
    return closedCatchingUpCount;
  }

  public int getPromotingCount() {
    return promotingCount;
  }

  public int getPromotedCount() {
    return promotedCount;
  }

  public int getFallbackCopyPendingCount() {
    return fallbackCopyPendingCount;
  }

  public int getStaleDrReplicaCount() {
    return staleDrReplicaCount;
  }

  public List<Entry> getTopLaggingContainers() {
    return topLaggingContainers;
  }

  public List<Entry> getWarningContainerSample() {
    return warningContainerSample;
  }

  public List<Entry> getCriticalContainerSample() {
    return criticalContainerSample;
  }

  public List<SCMDRReplicationManager.DRReplicaReport>
      getStaleDrReplicas() {
    return staleDrReplicas;
  }

  public static SCMDRReport getEmptyReport(boolean drEnabled) {
    return new SCMDRReport(drEnabled, 0,
            0, 0, 0, 0,
            0, 0, 0, 0,
            0, 0, 0,
            Collections.emptyList(), Collections.emptyList(),
            Collections.emptyList(), Collections.emptyList());
  }

  /**
   * Per-container RPO status entry.
   */
  public static final class Entry {
    private final long containerID;
    private final long rpoLagMillis;
    private final long durableBlockCommitSequenceId;
    private final long sourceBlockCommitSequenceId;
    private final SCMDRReplicationManager.RPOState rpoState;
    private final long oldestUnrecoveredPutBlockTime;
    private final long lastProgressReportTime;
    private final String target;
    private final String targetDataCenter;
    private final String activeSource;
    private final String failureCode;
    private final String message;
    private final String lifecycleState;
    private final long assignmentEpoch;
    private final long stateEnterTime;

    @SuppressWarnings("checkstyle:ParameterNumber")
    private Entry(long containerID, long rpoLagMillis,
        long durableBlockCommitSequenceId, long sourceBlockCommitSequenceId,
        SCMDRReplicationManager.RPOState rpoState,
        long oldestUnrecoveredPutBlockTime, long lastProgressReportTime,
        String target, String targetDataCenter, String activeSource,
        String failureCode, String message, String lifecycleState,
        long assignmentEpoch, long stateEnterTime) {
      this.containerID = containerID;
      this.rpoLagMillis = rpoLagMillis;
      this.durableBlockCommitSequenceId = durableBlockCommitSequenceId;
      this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
      this.rpoState = rpoState;
      this.oldestUnrecoveredPutBlockTime = oldestUnrecoveredPutBlockTime;
      this.lastProgressReportTime = lastProgressReportTime;
      this.target = target;
      this.targetDataCenter = targetDataCenter;
      this.activeSource = activeSource;
      this.failureCode = failureCode;
      this.message = message;
      this.lifecycleState = lifecycleState;
      this.assignmentEpoch = assignmentEpoch;
      this.stateEnterTime = stateEnterTime;
    }

    public long getContainerID() {
      return containerID;
    }

    public long getRpoLagMillis() {
      return rpoLagMillis;
    }

    public long getDurableBlockCommitSequenceId() {
      return durableBlockCommitSequenceId;
    }

    public long getSourceBlockCommitSequenceId() {
      return sourceBlockCommitSequenceId;
    }

    public SCMDRReplicationManager.RPOState getRpoState() {
      return rpoState;
    }

    public long getOldestUnrecoveredPutBlockTime() {
      return oldestUnrecoveredPutBlockTime;
    }

    public long getLastProgressReportTime() {
      return lastProgressReportTime;
    }

    public String getTarget() {
      return target;
    }

    public String getTargetDataCenter() {
      return targetDataCenter;
    }

    public String getActiveSource() {
      return activeSource;
    }

    public String getFailureCode() {
      return failureCode;
    }

    public String getMessage() {
      return message;
    }

    public String getLifecycleState() {
      return lifecycleState;
    }

    public long getAssignmentEpoch() {
      return assignmentEpoch;
    }

    public long getStateEnterTime() {
      return stateEnterTime;
    }

    /**
     * Builds a report entry from assignment and progress state.
     */
    public static final class Builder {
      private final long containerID;
      private long rpoLagMillis = -1L;
      private long durableBlockCommitSequenceId = -1L;
      private long sourceBlockCommitSequenceId = 0L;
      private SCMDRReplicationManager.RPOState rpoState =
          SCMDRReplicationManager.RPOState.UNKNOWN;
      private long oldestUnrecoveredPutBlockTime = 0L;
      private long lastProgressReportTime = 0L;
      private String target = "";
      private String targetDataCenter = "";
      private String activeSource = "";
      private String failureCode = "";
      private String message = "";
      private String lifecycleState = "";
      private long assignmentEpoch = -1L;
      private long stateEnterTime = -1L;

      public Builder(long containerID) {
        this.containerID = containerID;
      }

      public Builder setAssignment(SCMDRReplicationAssignment assignment) {
        if (assignment == null) {
          return this;
        }
        sourceBlockCommitSequenceId =
            assignment.getSourceBlockCommitSequenceId();
        target = formatDatanode(assignment.getTargetDn());
        targetDataCenter = assignment.getTargetDataCenter();
        if (!assignment.getSourceDns().isEmpty()) {
          activeSource = formatDatanode(assignment.getSourceDns().get(0));
        }
        lifecycleState = assignment.getState().name();
        assignmentEpoch = assignment.getAssignmentEpoch();
        stateEnterTime = assignment.getStateEnterTime();
        return this;
      }

      public Builder setProgress(SCMDRProgressState progress, long lagMillis,
          SCMDRReplicationManager.RPOState state) {
        rpoLagMillis = lagMillis;
        durableBlockCommitSequenceId =
            progress.getDurableBlockCommitSequenceId();
        sourceBlockCommitSequenceId =
            progress.getSourceBlockCommitSequenceId();
        rpoState = state;
        oldestUnrecoveredPutBlockTime =
            progress.getOldestUnrecoveredPutBlockTime();
        lastProgressReportTime = progress.getReportTime();
        String activeSourceUuid = progress.getActiveSourceUuid();
        if (activeSourceUuid != null && !activeSourceUuid.isEmpty()) {
          activeSource = activeSourceUuid;
        }
        failureCode = progress.getFailureCode();
        message = progress.getMessage();
        return this;
      }

      public Builder setCheckpoint(SCMDRProgressCheckpoint checkpoint,
          long lagMillis, SCMDRReplicationManager.RPOState state) {
        rpoLagMillis = lagMillis;
        durableBlockCommitSequenceId =
            checkpoint.getDurableBlockCommitSequenceId();
        sourceBlockCommitSequenceId =
            checkpoint.getSourceBlockCommitSequenceId();
        rpoState = state;
        oldestUnrecoveredPutBlockTime =
            checkpoint.getOldestUnrecoveredPutBlockTime();
        lastProgressReportTime = checkpoint.getLastReportReceivedTime();
        activeSource = "";
        if (checkpoint.getFailureCode() !=
            SCMDRProgressCheckpoint.FailureCode.UNKNOWN) {
          failureCode = checkpoint.getFailureCode().name();
        }
        message = checkpoint.getFailureMessage();
        return this;
      }

      public Entry build() {
        return new Entry(containerID, rpoLagMillis, durableBlockCommitSequenceId,
            sourceBlockCommitSequenceId, rpoState,
            oldestUnrecoveredPutBlockTime, lastProgressReportTime, target,
            targetDataCenter, activeSource, failureCode, message,
            lifecycleState, assignmentEpoch, stateEnterTime);
      }

      private static String formatDatanode(DatanodeDetails datanode) {
        String host = datanode.getHostName();
        if (host != null && !host.isEmpty()) {
          return host;
        }
        return datanode.getUuidString();
      }
    }
  }
}
