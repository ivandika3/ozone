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

import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableGaugeInt;
import org.apache.hadoop.metrics2.lib.MutableGaugeLong;
import org.apache.hadoop.ozone.util.MetricUtil;

/**
 * SCM-side DR replication metrics.
 */
@Metrics(about = "SCM DR replication metrics", context = "SCM")
public final class SCMDRMetrics {
  private static final String SOURCE_NAME = SCMDRMetrics.class.getSimpleName();
  private static SCMDRMetrics instance;
  private static final Map<String, SCMDRMetrics> INSTANCES = new HashMap<>();

  @Metric(about = "Maximum DR RPO lag in milliseconds.")
  private MutableGaugeLong maxRpoLagMillis;
  @Metric(about = "Number of DR containers in warning RPO state.")
  private MutableGaugeLong warningContainerCount;
  @Metric(about = "Number of DR containers in critical RPO state.")
  private MutableGaugeLong criticalContainerCount;
  @Metric(about = "Number of open containers protected by DR.")
  private MutableGaugeLong protectedOpenContainerCount;
  @Metric(about = "Number of DR containers pending promotion.")
  private MutableGaugeLong promotionPendingCount;
  @Metric(about = "Number of DR containers pending source replica deletion.")
  private MutableGaugeLong deletionPendingCount;
  @Metric(about = "Whether SCM DR replication is enabled.")
  private MutableGaugeInt drEnabled;
  @Metric(about = "Whether SCM DR replication reconciliation is runnable.")
  private MutableGaugeInt drReconciliationRunnable;
  @Metric(about = "Number of DR containers with unknown RPO state.")
  private MutableGaugeLong unknownRpoContainerCount;
  @Metric(about = "Number of active streaming DR assignments missing " +
      "current-epoch progress.")
  private MutableGaugeLong missingProgressContainerCount;
  @Metric(about = "Number of DR assignments in the OPEN state.")
  private MutableGaugeLong openAssignmentCount;
  @Metric(about = "Number of DR assignments in the CLOSED_CATCHING_UP state.")
  private MutableGaugeLong closedCatchingUpAssignmentCount;
  @Metric(about = "Number of DR assignments in the PROMOTING state.")
  private MutableGaugeLong promotingAssignmentCount;
  @Metric(about = "Number of DR assignments in the PROMOTED state.")
  private MutableGaugeLong promotedAssignmentCount;
  @Metric(about = "Number of DR assignments in the FALLBACK_COPY_PENDING state.")
  private MutableGaugeLong fallbackCopyPendingAssignmentCount;
  @Metric(about = "Number of DR reassignments blocked without a clean target.")
  private MutableGaugeLong reassignmentBlockedNoCleanTargetCount;
  @Metric(about = "Number of DR reassignments blocked by the attempt limit.")
  private MutableGaugeLong reassignmentBlockedMaxAttemptsCount;
  @Metric(about = "Number of DR assignments abandoned.")
  private MutableCounterLong assignmentAbandonCount;
  @Metric(about = "Number of DR assignments quarantined because the source " +
      "container metadata is missing.")
  private MutableGaugeLong missingSourceContainerAssignmentCount;

  private SCMDRMetrics() {
  }

  public static synchronized SCMDRMetrics create() {
    if (instance == null) {
      MetricsSystem ms = DefaultMetricsSystem.instance();
      instance = ms.register(SOURCE_NAME, "SCM DR replication metrics",
          new SCMDRMetrics());
    }
    return instance;
  }

  public static synchronized SCMDRMetrics create(String scmId) {
    String sourceName = MetricUtil.getMetricsSourceName(SOURCE_NAME, scmId);
    if (SOURCE_NAME.equals(sourceName)) {
      return create();
    }
    SCMDRMetrics metrics = INSTANCES.get(sourceName);
    if (metrics == null) {
      metrics = DefaultMetricsSystem.instance().register(sourceName,
          "SCM DR replication metrics", new SCMDRMetrics());
      INSTANCES.put(sourceName, metrics);
    }
    return metrics;
  }

  public static synchronized void unRegister() {
    instance = null;
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
  }

  public static synchronized void unRegister(String scmId) {
    String sourceName = MetricUtil.getMetricsSourceName(SOURCE_NAME, scmId);
    if (SOURCE_NAME.equals(sourceName)) {
      unRegister();
    } else {
      INSTANCES.remove(sourceName);
      DefaultMetricsSystem.instance().unregisterSource(sourceName);
    }
  }

  public void setMetrics(long maxRpoLag, int warningCount, int criticalCount,
      int protectedOpenCount, int promotionPending, int deletionPending) {
    maxRpoLagMillis.set(maxRpoLag);
    warningContainerCount.set(warningCount);
    criticalContainerCount.set(criticalCount);
    protectedOpenContainerCount.set(protectedOpenCount);
    promotionPendingCount.set(promotionPending);
    deletionPendingCount.set(deletionPending);
  }

  public void setReport(SCMDRReport report) {
    setMetrics(report.getMaxRpoLagMillis(), report.getWarningCount(),
        report.getCriticalCount(), report.getProtectedOpenContainerCount(),
        report.getPromotionPendingCount(), report.getDeletionPendingCount());
  }

  public void clearReplicationMetrics() {
    setMetrics(0L, 0, 0, 0, 0, 0);
    setAbnormalStatus(0, 0);
    setLifecycleStatus(0, 0, 0, 0, 0);
    setReassignmentBlockedStatus(0, 0);
    setMissingSourceContainerAssignmentCount(0);
  }

  public void setServiceStatus(boolean enabled, boolean runnable) {
    drEnabled.set(enabled ? 1 : 0);
    drReconciliationRunnable.set(runnable ? 1 : 0);
  }

  @SuppressWarnings("checkstyle:HiddenField")
  public void setAbnormalStatus(int unknownRpoContainerCount,
      int missingProgressContainerCount) {
    this.unknownRpoContainerCount.set(unknownRpoContainerCount);
    this.missingProgressContainerCount.set(missingProgressContainerCount);
  }

  @SuppressWarnings("checkstyle:HiddenField")
  public void setLifecycleStatus(int openAssignmentCount,
      int closedCatchingUpAssignmentCount, int promotingAssignmentCount,
      int promotedAssignmentCount, int fallbackCopyPendingAssignmentCount) {
    this.openAssignmentCount.set(openAssignmentCount);
    this.closedCatchingUpAssignmentCount.set(
        closedCatchingUpAssignmentCount);
    this.promotingAssignmentCount.set(promotingAssignmentCount);
    this.promotedAssignmentCount.set(promotedAssignmentCount);
    this.fallbackCopyPendingAssignmentCount.set(
        fallbackCopyPendingAssignmentCount);
  }

  @SuppressWarnings("checkstyle:HiddenField")
  public void setReassignmentBlockedStatus(
      int reassignmentBlockedNoCleanTargetCount,
      int reassignmentBlockedMaxAttemptsCount) {
    this.reassignmentBlockedNoCleanTargetCount.set(
        reassignmentBlockedNoCleanTargetCount);
    this.reassignmentBlockedMaxAttemptsCount.set(
        reassignmentBlockedMaxAttemptsCount);
  }

  public void incrAssignmentAbandonCount() {
    assignmentAbandonCount.incr();
  }

  public void setMissingSourceContainerAssignmentCount(int count) {
    missingSourceContainerAssignmentCount.set(count);
  }

  public long getMaxRpoLagMillis() {
    return maxRpoLagMillis.value();
  }

  public long getWarningContainerCount() {
    return warningContainerCount.value();
  }

  public long getCriticalContainerCount() {
    return criticalContainerCount.value();
  }

  public long getProtectedOpenContainerCount() {
    return protectedOpenContainerCount.value();
  }

  public long getPromotionPendingCount() {
    return promotionPendingCount.value();
  }

  public long getDeletionPendingCount() {
    return deletionPendingCount.value();
  }

  public long getDrEnabled() {
    return drEnabled.value();
  }

  public long getDrReconciliationRunnable() {
    return drReconciliationRunnable.value();
  }

  public long getUnknownRpoContainerCount() {
    return unknownRpoContainerCount.value();
  }

  public long getMissingProgressContainerCount() {
    return missingProgressContainerCount.value();
  }

  public long getOpenAssignmentCount() {
    return openAssignmentCount.value();
  }

  public long getClosedCatchingUpAssignmentCount() {
    return closedCatchingUpAssignmentCount.value();
  }

  public long getPromotingAssignmentCount() {
    return promotingAssignmentCount.value();
  }

  public long getPromotedAssignmentCount() {
    return promotedAssignmentCount.value();
  }

  public long getFallbackCopyPendingAssignmentCount() {
    return fallbackCopyPendingAssignmentCount.value();
  }

  public long getReassignmentBlockedNoCleanTargetCount() {
    return reassignmentBlockedNoCleanTargetCount.value();
  }

  public long getReassignmentBlockedMaxAttemptsCount() {
    return reassignmentBlockedMaxAttemptsCount.value();
  }

  public long getAssignmentAbandonCount() {
    return assignmentAbandonCount.value();
  }

  public long getMissingSourceContainerAssignmentCount() {
    return missingSourceContainerAssignmentCount.value();
  }
}
