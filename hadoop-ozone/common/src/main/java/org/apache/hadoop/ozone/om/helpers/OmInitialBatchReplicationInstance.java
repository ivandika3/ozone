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

package org.apache.hadoop.ozone.om.helpers;

import java.util.Objects;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.InitialBatchReplicationInstance;

/**
 * Initial batch replication instance.
 */
public final class OmInitialBatchReplicationInstance {
  private final String snapshotName;
  private final Long startTime;
  private final Long endTime;

  private OmInitialBatchReplicationInstance(String snapshotName, Long startTime, Long endTime) {
    this.snapshotName = snapshotName;
    this.startTime = startTime;
    this.endTime = endTime;
  }

  public String getSnapshotName() {
    return snapshotName;
  }

  public Long getStartTime() {
    return startTime;
  }

  public Long getEndTime() {
    return endTime;
  }

  public OmInitialBatchReplicationInstance copyObject() {
    return toBuilder().build();
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  public Builder toBuilder() {
    return newBuilder()
        .setSnapshotName(snapshotName)
        .setStartTime(startTime)
        .setEndTime(endTime);
  }

  /**
   * Builder for {@link OmInitialBatchReplicationInstance}.
   */
  public static class Builder {
    private String snapshotName;
    private Long startTime;
    private Long endTime;

    public Builder() {
    }

    public Builder setSnapshotName(String snapshotName) {
      this.snapshotName = snapshotName;
      return this;
    }

    public Builder setStartTime(Long startTime) {
      this.startTime = startTime;
      return this;
    }

    public Builder setEndTime(Long endTime) {
      this.endTime = endTime;
      return this;
    }

    public OmInitialBatchReplicationInstance build() {
      Objects.requireNonNull(snapshotName);
      return new OmInitialBatchReplicationInstance(snapshotName, startTime, endTime);
    }

  }

  public InitialBatchReplicationInstance getProtobuf() {
    InitialBatchReplicationInstance.Builder builder = InitialBatchReplicationInstance.newBuilder()
        .setSnapshotName(snapshotName);

    if (startTime != null) {
      builder.setStartTime(startTime);
    }

    if (endTime != null) {
      builder.setEndTime(endTime);
    }

    return builder.build();
  }

  public static OmInitialBatchReplicationInstance getFromProtobuf(
      InitialBatchReplicationInstance batchReplicationInstance) {
    OmInitialBatchReplicationInstance.Builder builder =
        OmInitialBatchReplicationInstance.newBuilder()
            .setSnapshotName(batchReplicationInstance.getSnapshotName());

    if (batchReplicationInstance.hasStartTime()) {
      builder.setStartTime(batchReplicationInstance.getStartTime());
    }

    if (batchReplicationInstance.hasEndTime()) {
      builder.setEndTime(batchReplicationInstance.getEndTime());
    }

    return builder.build();
  }
}
