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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.Collections;
import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests SCM DR metrics.
 */
class TestSCMDRMetrics {

  @AfterEach
  void tearDown() {
    SCMDRMetrics.unRegister();
    DefaultMetricsSystem.shutdown();
    DefaultMetricsSystem.setMiniClusterMode(false);
  }

  @Test
  void unregistersEachMiniClusterInstance() {
    DefaultMetricsSystem.setMiniClusterMode(true);
    MetricsSystem metricsSystem = DefaultMetricsSystem.instance();
    SCMDRMetrics first = SCMDRMetrics.create("scm-1");
    assertSame(first, SCMDRMetrics.create("scm-1"));
    SCMDRMetrics.create("scm-2");

    assertNotNull(metricsSystem.getSource("SCMDRMetrics-scm-1"));
    assertNotNull(metricsSystem.getSource("SCMDRMetrics-scm-2"));

    SCMDRMetrics.unRegister("scm-1");
    assertNull(metricsSystem.getSource("SCMDRMetrics-scm-1"));
    assertNull(metricsSystem.getSource("SCMDRMetrics-scm-1-1"));
    assertNotNull(metricsSystem.getSource("SCMDRMetrics-scm-2"));

    SCMDRMetrics.unRegister("scm-2");
    assertNull(metricsSystem.getSource("SCMDRMetrics-scm-2"));
  }

  @Test
  void recordsLatestRpoStatusSnapshot() {
    SCMDRMetrics subject = SCMDRMetrics.create();

    subject.setReport(new SCMDRReport(true,
        121_000L, 2, 1, 3, 4, 5,
        0, 0, 0, 0, 0, 0,
        Collections.emptyList(), Collections.emptyList(),
        Collections.emptyList(), Collections.emptyList()));

    assertThat(subject.getMaxRpoLagMillis()).isEqualTo(121_000L);
    assertThat(subject.getWarningContainerCount()).isEqualTo(2);
    assertThat(subject.getCriticalContainerCount()).isEqualTo(1);
    assertThat(subject.getProtectedOpenContainerCount()).isEqualTo(3);
    assertThat(subject.getPromotionPendingCount()).isEqualTo(4);
    assertThat(subject.getDeletionPendingCount()).isEqualTo(5);
  }

  @Test
  void recordsServiceTelemetryLifecycleAndRecoveryStatus() {
    SCMDRMetrics subject = SCMDRMetrics.create();

    subject.setServiceStatus(true, true);
    subject.setAbnormalStatus(2, 3);
    subject.setLifecycleStatus(4, 5, 6, 7, 8);
    subject.setReassignmentBlockedStatus(9, 10);

    assertThat(subject.getDrEnabled()).isEqualTo(1L);
    assertThat(subject.getDrReconciliationRunnable()).isEqualTo(1L);
    assertThat(subject.getUnknownRpoContainerCount()).isEqualTo(2L);
    assertThat(subject.getMissingProgressContainerCount()).isEqualTo(3L);
    assertThat(subject.getOpenAssignmentCount()).isEqualTo(4L);
    assertThat(subject.getClosedCatchingUpAssignmentCount()).isEqualTo(5L);
    assertThat(subject.getPromotingAssignmentCount()).isEqualTo(6L);
    assertThat(subject.getPromotedAssignmentCount()).isEqualTo(7L);
    assertThat(subject.getFallbackCopyPendingAssignmentCount()).isEqualTo(8L);
    assertThat(subject.getReassignmentBlockedNoCleanTargetCount())
        .isEqualTo(9L);
    assertThat(subject.getReassignmentBlockedMaxAttemptsCount())
        .isEqualTo(10L);
  }

  @Test
  void recordsAssignmentAbandonStatus() {
    SCMDRMetrics subject = SCMDRMetrics.create();

    subject.incrAssignmentAbandonCount();
    subject.incrAssignmentAbandonCount();
    subject.setMissingSourceContainerAssignmentCount(3);

    assertThat(subject.getAssignmentAbandonCount()).isEqualTo(2L);
    assertThat(subject.getMissingSourceContainerAssignmentCount())
        .isEqualTo(3L);

    subject.clearReplicationMetrics();

    assertThat(subject.getMissingSourceContainerAssignmentCount()).isZero();
    assertThat(subject.getAssignmentAbandonCount()).isEqualTo(2L);
  }
}
