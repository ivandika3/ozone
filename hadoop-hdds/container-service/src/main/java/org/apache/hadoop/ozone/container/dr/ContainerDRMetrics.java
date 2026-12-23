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

package org.apache.hadoop.ozone.container.dr;

import org.apache.hadoop.metrics2.MetricsSystem;
import org.apache.hadoop.metrics2.annotation.Metric;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.MutableCounterLong;
import org.apache.hadoop.metrics2.lib.MutableGaugeLong;

/**
 * Datanode-side DR stream metrics.
 */
@Metrics(about = "Datanode DR stream metrics", context = "dfs")
public final class ContainerDRMetrics {
  private static final String SOURCE_NAME =
      ContainerDRMetrics.class.getSimpleName();
  private static ContainerDRMetrics instance;

  @Metric(about = "Number of currently active DR target-pull streams.")
  private MutableGaugeLong activeStreams;
  @Metric(about = "Number of queued DR stream tasks.")
  private MutableGaugeLong queuedTasks;
  @Metric(about = "Number of DR delta batches applied.")
  private MutableCounterLong batches;
  @Metric(about = "Number of DR delta bytes applied.")
  private MutableCounterLong bytes;
  @Metric(about = "Number of DR stream failures.")
  private MutableCounterLong failures;
  @Metric(about = "Number of completed stale DR target cleanups.")
  private MutableCounterLong completedStaleTargetCleanups;

  private ContainerDRMetrics() {
  }

  public static synchronized ContainerDRMetrics create() {
    if (instance == null) {
      MetricsSystem ms = DefaultMetricsSystem.instance();
      instance = ms.register(SOURCE_NAME, "Datanode DR stream metrics",
          new ContainerDRMetrics());
    }
    return instance;
  }

  public static synchronized void unRegister() {
    instance = null;
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
  }

  public void setActiveStreams(long value) {
    activeStreams.set(value);
  }

  public void setQueuedTasks(long value) {
    queuedTasks.set(value);
  }

  public void incrBatches(long count) {
    batches.incr(count);
  }

  public void incrBytes(long count) {
    bytes.incr(count);
  }

  public void incrFailures() {
    failures.incr();
  }

  public void incrCompletedStaleTargetCleanups() {
    completedStaleTargetCleanups.incr();
  }

  public long getActiveStreams() {
    return activeStreams.value();
  }

  public long getQueuedTasks() {
    return queuedTasks.value();
  }

  public long getBatches() {
    return batches.value();
  }

  public long getBytes() {
    return bytes.value();
  }

  public long getFailures() {
    return failures.value();
  }

  public long getCompletedStaleTargetCleanups() {
    return completedStaleTargetCleanups.value();
  }
}
