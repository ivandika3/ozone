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
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.IncrementalReplicationInstance;

/**
 * Incremental replication instance.
 */
public class OmIncrementalReplicationInstance {
  private final String fromSnapshot;
  private final String toSnapshot;
  private final Long startTime;
  private final Long endTime;

  public OmIncrementalReplicationInstance(String fromSnapshot, String toSnapshot, Long startTime, Long endTime) {
    this.fromSnapshot = fromSnapshot;
    this.toSnapshot = toSnapshot;
    this.startTime = startTime;
    this.endTime = endTime;
  }

  public String getFromSnapshot() {
    return fromSnapshot;
  }

  public String getToSnapshot() {
    return toSnapshot;
  }

  public Long getStartTime() {
    return startTime;
  }

  public Long getEndTime() {
    return endTime;
  }

  public OmIncrementalReplicationInstance copyObject() {
    return toBuilder().build();
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  public Builder toBuilder() {
    return newBuilder()
        .setFromSnapshot(fromSnapshot)
        .setToSnapshot(toSnapshot)
        .setStartTime(startTime)
        .setEndTime(endTime);
  }

  /**
   * Builder for {@link OmIncrementalReplicationInstance}.
   */
  public static class Builder {
    private String fromSnapshot;
    private String toSnapshot;
    private Long startTime;
    private Long endTime;

    public Builder() {
    }

    public Builder setFromSnapshot(String fromSnapshot) {
      this.fromSnapshot = fromSnapshot;
      return this;
    }

    public Builder setToSnapshot(String toSnapshot) {
      this.toSnapshot = toSnapshot;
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

    public OmIncrementalReplicationInstance build() {
      Objects.requireNonNull(fromSnapshot);
      Objects.requireNonNull(toSnapshot);
      return new OmIncrementalReplicationInstance(fromSnapshot, toSnapshot, startTime, endTime);
    }

  }

  public IncrementalReplicationInstance getProtobuf() {
    IncrementalReplicationInstance.Builder builder = IncrementalReplicationInstance.newBuilder()
        .setFromSnapshot(fromSnapshot)
        .setToSnapshot(toSnapshot);

    if (startTime != null) {
      builder.setStartTime(startTime);
    }

    if (endTime != null) {
      builder.setEndTime(endTime);
    }

    return builder.build();
  }

  public static OmIncrementalReplicationInstance getFromProtobuf(
      IncrementalReplicationInstance incrementalReplicationInstance) {
    OmIncrementalReplicationInstance.Builder builder =
        OmIncrementalReplicationInstance.newBuilder()
            .setFromSnapshot(incrementalReplicationInstance.getFromSnapshot())
            .setToSnapshot(incrementalReplicationInstance.getToSnapshot());

    if (incrementalReplicationInstance.hasStartTime()) {
      builder.setStartTime(incrementalReplicationInstance.getStartTime());
    }

    if (incrementalReplicationInstance.hasEndTime()) {
      builder.setEndTime(incrementalReplicationInstance.getEndTime());
    }

    return builder.build();
  }
}
