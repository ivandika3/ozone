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

import java.time.Duration;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.apache.hadoop.hdds.conf.ReconfigurableConfig;

/**
 * SCM-side configuration for cross-DC container data replication.
 */
@ConfigGroup(prefix = "hdds.scm.dr.replication")
public class SCMDRReplicationConfig extends ReconfigurableConfig {
  public static final String PIPELINE_LIMIT = "hdds.scm.dr.replication.pipeline.limit";

  @Config(key = "hdds.scm.dr.replication.pipeline.limit", type = ConfigType.INT, defaultValue = "0",
      reconfigurable = true, tags = {ConfigTag.SCM},
      description = "Maximum non-closed DR pipelines across all tiers, replacing the ordinary cluster-level limit "
          + "for DR. Zero inherits ordinary pipeline sizing with DR pipelines counted independently. "
          + "Per-DN limits apply independently to DR and non-DR pipelines.")
  private volatile int pipelineLimit;

  @Config(key = "hdds.scm.dr.replication.progress.checkpoint.interval",
      type = ConfigType.TIME,
      defaultValue = "30s",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Minimum interval between persisted SCM DR progress " +
          "checkpoints for a stream.")
  private volatile Duration progressCheckpointInterval = Duration.ofSeconds(30);

  @Config(key = "hdds.scm.dr.replication.target.unresponsive.timeout",
      type = ConfigType.TIME,
      defaultValue = "2m",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "How long SCM waits without accepted target progress, or " +
          "with an unhealthy target during promotion or fallback copy, before " +
          "reassigning a DR target.")
  private volatile Duration targetUnresponsiveTimeout = Duration.ofMinutes(2);

  @Config(key = "hdds.scm.dr.replication.reassignment.cooldown",
      type = ConfigType.TIME,
      defaultValue = "2m",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Minimum time after a successful reassignment before SCM " +
          "may perform another RPO-triggered reassignment for the same " +
          "container. Explicit target rejection and unresponsive-target " +
          "reassignment are not blocked by this cooldown.")
  private volatile Duration reassignmentCooldown = Duration.ofMinutes(2);

  @Config(key = "hdds.scm.dr.replication.rpo.reassignment.enabled",
      type = ConfigType.BOOLEAN,
      defaultValue = "false",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Enables reassignment when SCM observes critical RPO with " +
          "sustained no durable target progress. Disabled by default so RPO " +
          "breaches remain alert-only until cross-DC performance is proven.")
  private volatile boolean rpoReassignmentEnabled;

  @Config(key = "hdds.scm.dr.replication.reassignment.max.attempts",
      type = ConfigType.INT,
      defaultValue = "1",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Maximum number of successful reassignments SCM allows " +
          "for one DR assignment lineage. Non-positive values disable " +
          "reassignment.")
  private volatile int reassignmentMaxAttempts = 1;

  @Config(key = "hdds.scm.dr.replication.reconciliation.interval",
      type = ConfigType.TIME,
      defaultValue = "30s",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Interval for SCM DR assignment reconciliation tasks, " +
          "including promotion command retries and promoted assignment cleanup.")
  private volatile Duration reconciliationInterval = Duration.ofSeconds(30);

  @Config(key = "hdds.scm.dr.replication.wait.after.safe.mode.exit",
      type = ConfigType.TIME,
      defaultValue = "5s",
      tags = {ConfigTag.SCM},
      description = "How long SCM DR replication waits after SCM becomes " +
          "leader-ready and exits safe mode before reconciling DR assignments.")
  private Duration waitAfterSafeModeExit = Duration.ofSeconds(5);

  @Config(key = "hdds.scm.dr.replication.promoted.assignment.retention",
      type = ConfigType.TIME,
      defaultValue = "1h",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "How long SCM retains promoted DR assignment and " +
          "progress rows for diagnostics before deleting them together.")
  private volatile Duration promotedAssignmentRetention = Duration.ofHours(1);

  @Config(key = "hdds.scm.dr.replication.assignment.abandon.enabled",
      type = ConfigType.BOOLEAN,
      defaultValue = "false",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Enables automatic abandonment of unfinished DR " +
          "assignments whose source container is explicitly DELETED or whose " +
          "closed container has a complete healthy normal replica in the target DC. Disabled " +
          "by default. Enable only after every SCM supports the replicated " +
          "abandonment operation; downgrade after first use is unsupported.")
  private volatile boolean assignmentAbandonEnabled;

  @Config(key = "hdds.scm.dr.replication.assignment.abandon.limit",
      type = ConfigType.INT,
      defaultValue = "100",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Maximum number of eligible DR assignments to " +
          "abandon and matching cleanup commands to dispatch per " +
          "reconciliation pass.")
  private volatile int assignmentAbandonLimit = 100;

  @Config(key = "hdds.scm.dr.replication.rpo.warning.threshold",
      type = ConfigType.TIME,
      defaultValue = "90s",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "RPO lag threshold that marks a DR stream as warning.")
  private volatile Duration rpoWarningThreshold = Duration.ofSeconds(90);

  @Config(key = "hdds.scm.dr.replication.rpo.critical.threshold",
      type = ConfigType.TIME,
      defaultValue = "120s",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "RPO lag threshold that marks a DR stream as critical. " +
          "When RPO reassignment is enabled, the target must also make no " +
          "durable progress for this duration before reassignment.")
  private volatile Duration rpoCriticalThreshold = Duration.ofSeconds(120);

  @PostConstruct
  public void validate() {
    if (pipelineLimit < 0) {
      throw new IllegalArgumentException("pipeline.limit must not be negative");
    }
    requirePositive(progressCheckpointInterval, "progress.checkpoint.interval");
    requirePositive(targetUnresponsiveTimeout, "target.unresponsive.timeout");
    requirePositive(reassignmentCooldown, "reassignment.cooldown");
    requirePositive(reconciliationInterval, "reconciliation.interval");
    requireNonNegative(promotedAssignmentRetention,
        "promoted.assignment.retention");
    requirePositive(assignmentAbandonLimit,
        "assignment.abandon.limit");
    requirePositive(rpoWarningThreshold, "rpo.warning.threshold");
    requirePositive(rpoCriticalThreshold, "rpo.critical.threshold");
    if (rpoWarningThreshold.compareTo(rpoCriticalThreshold) > 0) {
      throw new IllegalArgumentException("rpo.warning.threshold must be less " +
          "than or equal to rpo.critical.threshold");
    }
  }

  private static void requirePositive(Duration value, String key) {
    if (value == null || value.isZero() || value.isNegative()) {
      throw new IllegalArgumentException(key + " must be greater than zero");
    }
  }

  private static void requireNonNegative(Duration value, String key) {
    if (value == null || value.isNegative()) {
      throw new IllegalArgumentException(key + " must not be negative");
    }
  }

  private static void requirePositive(int value, String key) {
    if (value <= 0) {
      throw new IllegalArgumentException(key + " must be greater than zero");
    }
  }

  public Duration getProgressCheckpointInterval() {
    return progressCheckpointInterval;
  }

  public void setProgressCheckpointInterval(
      Duration progressCheckpointInterval) {
    this.progressCheckpointInterval = progressCheckpointInterval;
  }

  public Duration getTargetUnresponsiveTimeout() {
    return targetUnresponsiveTimeout;
  }

  public void setTargetUnresponsiveTimeout(
      Duration targetUnresponsiveTimeout) {
    this.targetUnresponsiveTimeout = targetUnresponsiveTimeout;
  }

  public Duration getReassignmentCooldown() {
    return reassignmentCooldown == null ? Duration.ZERO :
        reassignmentCooldown;
  }

  public void setReassignmentCooldown(Duration reassignmentCooldown) {
    this.reassignmentCooldown = reassignmentCooldown;
  }

  public boolean isRpoReassignmentEnabled() {
    return rpoReassignmentEnabled;
  }

  public void setRpoReassignmentEnabled(boolean rpoReassignmentEnabled) {
    this.rpoReassignmentEnabled = rpoReassignmentEnabled;
  }

  public int getReassignmentMaxAttempts() {
    return reassignmentMaxAttempts;
  }

  public void setReassignmentMaxAttempts(int reassignmentMaxAttempts) {
    this.reassignmentMaxAttempts = reassignmentMaxAttempts;
  }

  public Duration getReconciliationInterval() {
    return reconciliationInterval;
  }

  public void setReconciliationInterval(Duration reconciliationInterval) {
    this.reconciliationInterval = reconciliationInterval;
  }

  public Duration getWaitAfterSafeModeExit() {
    return waitAfterSafeModeExit;
  }

  public void setWaitAfterSafeModeExit(Duration waitAfterSafeModeExit) {
    this.waitAfterSafeModeExit = waitAfterSafeModeExit;
  }

  public Duration getPromotedAssignmentRetention() {
    return promotedAssignmentRetention;
  }

  public void setPromotedAssignmentRetention(
      Duration promotedAssignmentRetention) {
    this.promotedAssignmentRetention = promotedAssignmentRetention;
  }

  public boolean isAssignmentAbandonEnabled() {
    return assignmentAbandonEnabled;
  }

  public void setAssignmentAbandonEnabled(
      boolean assignmentAbandonEnabled) {
    this.assignmentAbandonEnabled = assignmentAbandonEnabled;
  }

  public int getAssignmentAbandonLimit() {
    return assignmentAbandonLimit;
  }

  public void setAssignmentAbandonLimit(
      int assignmentAbandonLimit) {
    requirePositive(assignmentAbandonLimit,
        "assignment.abandon.limit");
    this.assignmentAbandonLimit = assignmentAbandonLimit;
  }

  public Duration getRpoWarningThreshold() {
    return rpoWarningThreshold;
  }

  public void setRpoWarningThreshold(Duration rpoWarningThreshold) {
    this.rpoWarningThreshold = rpoWarningThreshold;
  }

  public Duration getRpoCriticalThreshold() {
    return rpoCriticalThreshold;
  }

  public void setRpoCriticalThreshold(Duration rpoCriticalThreshold) {
    this.rpoCriticalThreshold = rpoCriticalThreshold;
  }
}
