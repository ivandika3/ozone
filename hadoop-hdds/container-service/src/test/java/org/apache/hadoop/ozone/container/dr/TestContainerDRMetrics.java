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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests datanode DR stream metrics.
 */
class TestContainerDRMetrics {

  @AfterEach
  void tearDown() {
    ContainerDRMetrics.unRegister();
  }

  @Test
  void recordsStreamResourceAndBatchCounters() {
    ContainerDRMetrics subject = ContainerDRMetrics.create();

    subject.setActiveStreams(2);
    subject.setQueuedTasks(3);
    subject.incrBatches(4);
    subject.incrBytes(16_384L);
    subject.incrFailures();
    subject.incrCompletedStaleTargetCleanups();

    assertThat(subject.getActiveStreams()).isEqualTo(2);
    assertThat(subject.getQueuedTasks()).isEqualTo(3);
    assertThat(subject.getBatches()).isEqualTo(4);
    assertThat(subject.getBytes()).isEqualTo(16_384L);
    assertThat(subject.getFailures()).isEqualTo(1);
    assertThat(subject.getCompletedStaleTargetCleanups()).isEqualTo(1);
  }
}
