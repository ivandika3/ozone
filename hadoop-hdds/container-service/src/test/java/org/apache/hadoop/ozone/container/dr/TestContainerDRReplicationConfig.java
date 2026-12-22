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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Modifier;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.ReconfigurationHandler;
import org.junit.jupiter.api.Test;

class TestContainerDRReplicationConfig {

  @Test
  void defaultsUseSeparateBoundedDrStreamResources() {
    OzoneConfiguration conf = new OzoneConfiguration();
    ContainerDRReplicationConfig subject =
        conf.getObject(ContainerDRReplicationConfig.class);

    assertThat(subject.getMaxStreams()).isEqualTo(10);
    assertThat(subject.getQueueLimit()).isEqualTo(1024);
    assertThat(subject.getMaxBatchBytes()).isEqualTo(128L * 1024 * 1024);
    assertThat(subject.getMaxBatchSerializedBytes())
        .isEqualTo(16L * 1024 * 1024);
    assertThat(subject.getMaxBatchRecords()).isEqualTo(1000);
    assertThat(subject.getDeltaFetchTimeout().toMillis()).isEqualTo(35000);
    assertThat(subject.getBlockFetchAttemptTimeout().toMillis())
        .isEqualTo(90000);
    assertThat(subject.getBlockFetchTimeout().toMillis()).isEqualTo(300000);
    assertThat(subject.getCleanupTaskTimeout().toMillis()).isEqualTo(30000);
    assertThat(subject.getStaleCommandRetention()).isEqualTo(
        java.time.Duration.ofHours(24));
    assertThat(subject.getApplyParallelism()).isEqualTo(4);
  }

  @Test
  void applyParallelismMustBePositive() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("hdds.datanode.dr.replication.apply.parallelism", 0);

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("apply.parallelism");
  }

  @Test
  void streamAndApplyLimitsMustNotOverflow() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("hdds.datanode.dr.replication.streams.limit",
        Integer.MAX_VALUE);
    conf.setInt("hdds.datanode.dr.replication.apply.parallelism", 2);

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("streams.limit");
  }

  @Test
  void cleanupTaskTimeoutMustBePositive() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hdds.datanode.dr.replication.cleanup.task.timeout", "0s");

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("cleanup.task.timeout");
  }

  @Test
  void staleCommandRetentionMustBePositive() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hdds.datanode.dr.replication.stale.command.retention", "0s");

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("stale.command.retention");
  }

  @Test
  void blockFetchTimeoutMustCoverOneAttempt() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hdds.datanode.dr.replication.block.fetch.attempt.timeout", "2m");
    conf.set("hdds.datanode.dr.replication.block.fetch.timeout", "1m");

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("block.fetch.timeout");
  }

  @Test
  void blockResponseMustFitGrpcTransport() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hdds.datanode.dr.replication.block.response.max.bytes", "65MB");

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("block.response.max.bytes");
  }

  @Test
  void deltaBatchMustFitGrpcTransport() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set("hdds.datanode.dr.replication.batch.max.serialized.bytes",
        "65MB");

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("batch.max.serialized.bytes");
  }

  @Test
  void streamAndQueueLimitsMustBePositive() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setInt("hdds.datanode.dr.replication.streams.limit", 0);

    assertThatThrownBy(() ->
        conf.getObject(ContainerDRReplicationConfig.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("streams.limit");
  }

  @Test
  void deltaFetchTimeoutAndStreamsLimitCanBeReconfigured() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    ContainerDRReplicationConfig subject =
        conf.getObject(ContainerDRReplicationConfig.class);
    ReconfigurationHandler handler =
        new ReconfigurationHandler("DN", conf, operation -> { });
    handler.register(subject);

    handler.reconfigurePropertyImpl(
        "hdds.datanode.dr.replication.delta.fetch.timeout", "1m");
    handler.reconfigurePropertyImpl(
        "hdds.datanode.dr.replication.streams.limit", "12");

    assertThat(handler.listReconfigureProperties()).containsExactlyInAnyOrder(
        "hdds.datanode.dr.replication.delta.fetch.timeout",
        "hdds.datanode.dr.replication.streams.limit");
    assertThat(subject.getDeltaFetchTimeout()).isEqualTo(java.time.Duration.ofMinutes(1));
    assertThat(subject.getMaxStreams()).isEqualTo(12);
  }

  @Test
  void deltaFetchTimeoutIsSafelyPublished() throws Exception {
    assertThat(Modifier.isVolatile(ContainerDRReplicationConfig.class
        .getDeclaredField("deltaFetchTimeout").getModifiers())).isTrue();
  }
}
