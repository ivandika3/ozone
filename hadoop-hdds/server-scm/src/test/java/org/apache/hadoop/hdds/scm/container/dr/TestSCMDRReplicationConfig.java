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

import java.lang.reflect.Modifier;
import java.time.Duration;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.ReconfigurationHandler;
import org.junit.jupiter.api.Test;

class TestSCMDRReplicationConfig {

  @Test
  void drPipelineCapIsLiveAndRejectsNegativeValues() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    SCMDRReplicationConfig subject = conf.getObject(SCMDRReplicationConfig.class);
    ReconfigurationHandler handler = new ReconfigurationHandler("SCM", conf, operation -> { });
    handler.register(subject);
    String property = "hdds.scm.dr.replication.pipeline.limit";
    assertThat(handler.listReconfigureProperties()).contains(property);
    handler.reconfigureProperty(property, "2");
    assertThat(conf.getInt(property, 0)).isEqualTo(2);
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> handler.reconfigureProperty(property, "-1"))
        .isInstanceOf(org.apache.hadoop.conf.ReconfigurationException.class);
    assertThat(conf.getInt(property, 0)).isEqualTo(2);
  }

  @Test
  void defaultsKeepDrDisabledAndUseAcceptedThresholds() {
    OzoneConfiguration conf = new OzoneConfiguration();
    SCMDRReplicationConfig subject =
        conf.getObject(SCMDRReplicationConfig.class);

    assertThat(subject.getTargetUnresponsiveTimeout())
        .isEqualTo(Duration.ofMinutes(2));
    assertThat(subject.getProgressCheckpointInterval().toMillis())
        .isEqualTo(30000);
    assertThat(subject.getReconciliationInterval().toMillis()).isEqualTo(30000);
    assertThat(subject.getWaitAfterSafeModeExit().toMillis()).isEqualTo(5000);
    assertThat(subject.getPromotedAssignmentRetention().toMillis())
        .isEqualTo(3600000);
    assertThat(subject.isAssignmentAbandonEnabled()).isFalse();
    assertThat(subject.getAssignmentAbandonLimit()).isEqualTo(100);
    assertThat(subject.getRpoWarningThreshold().toMillis()).isEqualTo(90000);
    assertThat(subject.getRpoCriticalThreshold().toMillis()).isEqualTo(120000);
  }

  @Test
  void configuredTargetUnresponsiveTimeoutOverridesDefault() {
    SCMDRReplicationConfig subject = new SCMDRReplicationConfig();
    subject.setTargetUnresponsiveTimeout(Duration.ofSeconds(45));

    assertThat(subject.getTargetUnresponsiveTimeout())
        .isEqualTo(Duration.ofSeconds(45));
  }

  @Test
  void operationalPropertiesCanBeReconfigured() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    SCMDRReplicationConfig subject =
        conf.getObject(SCMDRReplicationConfig.class);
    ReconfigurationHandler handler =
        new ReconfigurationHandler("SCM", conf, operation -> { });
    handler.register(subject);

    handler.reconfigurePropertyImpl(
        "hdds.scm.dr.replication.reassignment.max.attempts", "3");
    handler.reconfigurePropertyImpl(
        "hdds.scm.dr.replication.rpo.critical.threshold", "3m");
    handler.reconfigurePropertyImpl(
        "hdds.scm.dr.replication.assignment.abandon.enabled", "true");
    handler.reconfigurePropertyImpl(
        "hdds.scm.dr.replication.assignment.abandon.limit", "25");

    assertThat(handler.listReconfigureProperties()).containsExactlyInAnyOrder(
        "hdds.scm.dr.replication.pipeline.limit",
        "hdds.scm.dr.replication.progress.checkpoint.interval",
        "hdds.scm.dr.replication.target.unresponsive.timeout",
        "hdds.scm.dr.replication.reassignment.cooldown",
        "hdds.scm.dr.replication.rpo.reassignment.enabled",
        "hdds.scm.dr.replication.reassignment.max.attempts",
        "hdds.scm.dr.replication.reconciliation.interval",
        "hdds.scm.dr.replication.promoted.assignment.retention",
        "hdds.scm.dr.replication.assignment.abandon.enabled",
        "hdds.scm.dr.replication.assignment.abandon.limit",
        "hdds.scm.dr.replication.rpo.warning.threshold",
        "hdds.scm.dr.replication.rpo.critical.threshold");
    assertThat(subject.getReassignmentMaxAttempts()).isEqualTo(3);
    assertThat(subject.getRpoCriticalThreshold()).isEqualTo(Duration.ofMinutes(3));
    assertThat(subject.isAssignmentAbandonEnabled()).isTrue();
    assertThat(subject.getAssignmentAbandonLimit()).isEqualTo(25);
  }

  @Test
  void negativeReassignmentLimitRemainsSupported() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    SCMDRReplicationConfig subject =
        conf.getObject(SCMDRReplicationConfig.class);
    ReconfigurationHandler handler =
        new ReconfigurationHandler("SCM", conf, operation -> { });
    handler.register(subject);

    handler.reconfigurePropertyImpl(
        "hdds.scm.dr.replication.reassignment.max.attempts", "-1");

    assertThat(subject.getReassignmentMaxAttempts()).isEqualTo(-1);
  }

  @Test
  void zeroPromotedAssignmentRetentionRemainsSupported() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hdds.scm.dr.replication.promoted.assignment.retention", "0s");

    SCMDRReplicationConfig subject =
        conf.getObject(SCMDRReplicationConfig.class);

    assertThat(subject.getPromotedAssignmentRetention()).isEqualTo(Duration.ZERO);
  }

  @Test
  void reconfigurablePropertiesAreSafelyPublished() throws Exception {
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("progressCheckpointInterval").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("targetUnresponsiveTimeout").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("reassignmentCooldown").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("rpoReassignmentEnabled").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("reassignmentMaxAttempts").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("reconciliationInterval").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("promotedAssignmentRetention").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("assignmentAbandonEnabled").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("assignmentAbandonLimit").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("rpoWarningThreshold").getModifiers())).isTrue();
    assertThat(Modifier.isVolatile(SCMDRReplicationConfig.class
        .getDeclaredField("rpoCriticalThreshold").getModifiers())).isTrue();
  }

}
