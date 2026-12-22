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

package org.apache.hadoop.hdds.scm.dc;

import static org.apache.ozone.test.MetricsAsserts.assertCounter;
import static org.apache.ozone.test.MetricsAsserts.assertGauge;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hadoop.hdds.scm.dc.DataCenterAutoShadowMonitor.DataCenterNodeStats;
import org.apache.hadoop.metrics2.AbstractMetric;
import org.apache.hadoop.metrics2.MetricsRecord;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsTag;
import org.apache.hadoop.metrics2.impl.MetricsCollectorImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TestDataCenterAutoShadowMetrics {
  private DataCenterAutoShadowMetrics metrics;

  @AfterEach
  void cleanup() {
    if (metrics != null) {
      metrics.unregister();
    }
  }

  @Test
  void publishesAggregateAndPerDataCenterMetrics() {
    metrics = DataCenterAutoShadowMetrics.create();
    DataCenterNodeStats stats = DataCenterAutoShadowMonitor.evaluate(
        Collections.singletonMap("dc1", new DataCenterNodeStats(4, 2)),
        Collections.singleton("dc2"), Collections.singleton("dc2"), 30)
        .getStats().get("dc1");

    metrics.update("dc1", stats, true);
    metrics.setAutoShadowDataCenters(1);
    metrics.incrementLastDataCenterSafetySuppressions();
    metrics.incrementLastDataCenterSafetySuppression("dc1");
    metrics.incrementPipelineClosureAttempt("dc1");
    metrics.incrementPipelineClosureSuccess("dc1");

    MetricsRecordBuilder record = getMetrics(metrics);
    assertGauge("AutoShadowDataCenters", 1L, record);
    assertCounter("LastDataCenterSafetySuppressions", 1L, record);
    assertGauge("AutoShadow", 1L, record);
    assertGauge("EligibleDatanodes", 4L, record);
    assertGauge("UnavailableDatanodes", 2L, record);
    assertGauge("TriggerDatanodes", 2L, record);
    assertCounter("SafetySuppressions", 1L, record);
    assertCounter("PipelineClosureAttempts", 1L, record);
    assertCounter("PipelineClosureSuccesses", 1L, record);

    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    metrics.getMetrics(collector, true);
    assertThat(metricValue(findRecord(collector, "dc1"),
        "SafetySuppressions")).isEqualTo(1);
  }

  @Test
  void replacesPersistedAutoShadowState() {
    metrics = DataCenterAutoShadowMetrics.create();
    metrics.setAutoShadowDataCenters(Collections.singleton("dc1"));

    metrics.setAutoShadowDataCenters(Collections.singleton("dc2"));

    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    metrics.getMetrics(collector, true);
    assertThat(metricValue(findRecord(collector, "dc1"), "AutoShadow"))
        .isZero();
    assertThat(metricValue(findRecord(collector, "dc2"), "AutoShadow"))
        .isEqualTo(1);
  }

  @Test
  void clearsObservedGaugesForMissingDataCenters() {
    metrics = DataCenterAutoShadowMetrics.create();
    Map<String, DataCenterNodeStats> initial = new LinkedHashMap<>();
    initial.put("dc1", stats(4, 1));
    initial.put("dc2", stats(3, 2));
    metrics.updateSnapshot(initial, Collections.emptySet());
    metrics.incrementPipelineClosureAttempt("dc2");

    metrics.updateSnapshot(Collections.singletonMap(
        "dc1", stats(4, 0)),
        Collections.emptySet());

    MetricsCollectorImpl collector = new MetricsCollectorImpl();
    metrics.getMetrics(collector, true);
    MetricsRecord dc2 = findRecord(collector, "dc2");
    assertThat(metricValue(dc2, "AutoShadow")).isZero();
    assertThat(metricValue(dc2, "EligibleDatanodes")).isZero();
    assertThat(metricValue(dc2, "UnavailableDatanodes")).isZero();
    assertThat(metricValue(dc2, "TriggerDatanodes")).isZero();
    assertThat(metricValue(dc2, "PipelineClosureAttempts")).isEqualTo(1);
  }

  private static DataCenterNodeStats stats(int eligible, int unavailable) {
    return DataCenterAutoShadowMonitor.evaluate(
        Collections.singletonMap("dc",
            new DataCenterNodeStats(eligible, unavailable)),
        Collections.emptySet(), Collections.emptySet(), 30)
        .getStats().get("dc");
  }

  private static MetricsRecord findRecord(MetricsCollectorImpl collector,
      String dataCenter) {
    for (MetricsRecord record : collector.getRecords()) {
      for (MetricsTag tag : record.tags()) {
        if ("DataCenter".equals(tag.name()) &&
            dataCenter.equals(tag.value())) {
          return record;
        }
      }
    }
    throw new AssertionError("No metrics record for " + dataCenter);
  }

  private static long metricValue(MetricsRecord record, String metricName) {
    for (AbstractMetric metric : record.metrics()) {
      if (metricName.equals(metric.name())) {
        return metric.value().longValue();
      }
    }
    throw new AssertionError("No metric exported with name " + metricName);
  }
}
