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

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hdds.scm.dc.DataCenterAutoShadowMonitor.DataCenterNodeStats;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsInfo;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.MetricsTag;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.Interns;
import org.apache.hadoop.metrics2.lib.MetricsRegistry;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableGaugeLong;
import org.apache.hadoop.ozone.OzoneConsts;

/**
 * Metrics for automatic data center shadowing.
 */
@Metrics(about = "Data Center Automatic Shadow Metrics",
    context = OzoneConsts.OZONE)
final class DataCenterAutoShadowMetrics implements MetricsSource {
  static final String SOURCE_NAME =
      DataCenterAutoShadowMetrics.class.getSimpleName();

  private static final MetricsInfo DATA_CENTER = Interns.info(
      "DataCenter", "Data center name");
  private static final MetricsInfo AUTO_SHADOW = Interns.info(
      "AutoShadow", "Whether the data center is automatically shadowed");
  private static final MetricsInfo ELIGIBLE_DATANODES = Interns.info(
      "EligibleDatanodes", "Eligible datanodes in the data center");
  private static final MetricsInfo UNAVAILABLE_DATANODES = Interns.info(
      "UnavailableDatanodes", "Unavailable datanodes in the data center");
  private static final MetricsInfo TRIGGER_DATANODES = Interns.info(
      "TriggerDatanodes", "Unavailable datanodes required to trigger shadow");
  private static final MetricsInfo SAFETY_SUPPRESSIONS = Interns.info(
      "SafetySuppressions", "Automatic shadow safety suppressions");
  private static final MetricsInfo PIPELINE_CLOSURE_ATTEMPTS = Interns.info(
      "PipelineClosureAttempts", "Pipeline closure attempts for the data center");
  private static final MetricsInfo PIPELINE_CLOSURE_SUCCESSES = Interns.info(
      "PipelineClosureSuccesses", "Successful pipeline closure attempts");

  @Metric("Number of automatically shadowed data centers.")
  private MutableGaugeLong autoShadowDataCenters;

  @Metric("Number of automatic shadow evaluations suppressed to keep an "
      + "eligible data center available.")
  private MutableCounterLong lastDataCenterSafetySuppressions;

  private final MetricsRegistry registry = new MetricsRegistry(SOURCE_NAME);

  private final Map<String, DataCenterMetrics> metricsByDataCenter =
      new HashMap<>();

  static DataCenterAutoShadowMetrics create() {
    MetricsSource existing =
        DefaultMetricsSystem.instance().getSource(SOURCE_NAME);
    if (existing instanceof DataCenterAutoShadowMetrics) {
      return (DataCenterAutoShadowMetrics) existing;
    }
    return DefaultMetricsSystem.instance().register(SOURCE_NAME,
        "Metrics for automatic data center shadowing",
        new DataCenterAutoShadowMetrics());
  }

  private DataCenterAutoShadowMetrics() {
  }

  synchronized void update(String dataCenter, DataCenterNodeStats stats,
      boolean autoShadow) {
    DataCenterMetrics metrics = metricsByDataCenter.computeIfAbsent(
        dataCenter, ignored -> new DataCenterMetrics());
    metrics.autoShadow = autoShadow ? 1 : 0;
    metrics.eligibleDatanodes = stats.getEligibleCount();
    metrics.unavailableDatanodes = stats.getUnavailableCount();
    metrics.triggerDatanodes = stats.getTriggerCount();
  }

  synchronized void updateSnapshot(
      Map<String, DataCenterNodeStats> observedStats,
      Collection<String> autoShadowedDataCenters) {
    Set<String> retainedDataCenters = new HashSet<>(observedStats.keySet());
    retainedDataCenters.addAll(autoShadowedDataCenters);
    Iterator<Map.Entry<String, DataCenterMetrics>> iterator =
        metricsByDataCenter.entrySet().iterator();
    while (iterator.hasNext()) {
      Map.Entry<String, DataCenterMetrics> entry = iterator.next();
      DataCenterMetrics metrics = entry.getValue();
      metrics.clearGauges();
      if (!retainedDataCenters.contains(entry.getKey()) &&
          !metrics.hasHistoricalCounters()) {
        iterator.remove();
      }
    }
    observedStats.forEach((dataCenter, stats) ->
        update(dataCenter, stats, false));
    autoShadowedDataCenters.forEach(dataCenter ->
        metricsByDataCenter.computeIfAbsent(dataCenter,
            ignored -> new DataCenterMetrics()).autoShadow = 1);
  }

  synchronized void setAutoShadow(String dataCenter, boolean autoShadow) {
    metricsByDataCenter.computeIfAbsent(dataCenter,
        ignored -> new DataCenterMetrics()).autoShadow =
        autoShadow ? 1 : 0;
  }

  synchronized void setAutoShadowDataCenters(long count) {
    autoShadowDataCenters.set(count);
  }

  synchronized void setAutoShadowDataCenters(
      Collection<String> dataCenters) {
    metricsByDataCenter.values().forEach(metrics -> metrics.autoShadow = 0);
    dataCenters.forEach(dataCenter -> metricsByDataCenter.computeIfAbsent(
        dataCenter, ignored -> new DataCenterMetrics()).autoShadow = 1);
    autoShadowDataCenters.set(dataCenters.size());
  }

  synchronized void incrementLastDataCenterSafetySuppressions() {
    lastDataCenterSafetySuppressions.incr();
  }

  synchronized void incrementLastDataCenterSafetySuppression(
      String dataCenter) {
    metricsByDataCenter.computeIfAbsent(dataCenter,
        ignored -> new DataCenterMetrics()).safetySuppressions++;
  }

  synchronized void incrementPipelineClosureAttempt(String dataCenter) {
    metricsByDataCenter.computeIfAbsent(dataCenter,
        ignored -> new DataCenterMetrics()).pipelineClosureAttempts++;
  }

  synchronized void incrementPipelineClosureSuccess(String dataCenter) {
    metricsByDataCenter.computeIfAbsent(dataCenter,
        ignored -> new DataCenterMetrics()).pipelineClosureSuccesses++;
  }

  @Override
  public synchronized void getMetrics(MetricsCollector collector, boolean all) {
    MetricsRecordBuilder aggregate = collector.addRecord(SOURCE_NAME);
    autoShadowDataCenters.snapshot(aggregate, all);
    lastDataCenterSafetySuppressions.snapshot(aggregate, all);
    MetricsRecordBuilder record = aggregate;
    for (Map.Entry<String, DataCenterMetrics> entry :
        metricsByDataCenter.entrySet()) {
      DataCenterMetrics metrics = entry.getValue();
      record = record.endRecord().addRecord(SOURCE_NAME)
          .add(new MetricsTag(DATA_CENTER, entry.getKey()))
          .addGauge(AUTO_SHADOW, metrics.autoShadow)
          .addGauge(ELIGIBLE_DATANODES, metrics.eligibleDatanodes)
          .addGauge(UNAVAILABLE_DATANODES, metrics.unavailableDatanodes)
          .addGauge(TRIGGER_DATANODES, metrics.triggerDatanodes)
          .addCounter(SAFETY_SUPPRESSIONS, metrics.safetySuppressions)
          .addCounter(PIPELINE_CLOSURE_ATTEMPTS,
              metrics.pipelineClosureAttempts)
          .addCounter(PIPELINE_CLOSURE_SUCCESSES,
              metrics.pipelineClosureSuccesses);
    }
    record.endRecord();
  }

  void unregister() {
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
  }

  private static final class DataCenterMetrics {
    private long autoShadow;
    private long eligibleDatanodes;
    private long unavailableDatanodes;
    private long triggerDatanodes;
    private long safetySuppressions;
    private long pipelineClosureAttempts;
    private long pipelineClosureSuccesses;

    private void clearGauges() {
      autoShadow = 0;
      eligibleDatanodes = 0;
      unavailableDatanodes = 0;
      triggerDatanodes = 0;
    }

    private boolean hasHistoricalCounters() {
      return safetySuppressions > 0 ||
          pipelineClosureAttempts > 0 ||
          pipelineClosureSuccesses > 0;
    }
  }
}
