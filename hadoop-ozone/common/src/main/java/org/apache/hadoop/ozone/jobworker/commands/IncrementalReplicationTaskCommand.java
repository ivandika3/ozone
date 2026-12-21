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

package org.apache.hadoop.ozone.jobworker.commands;

import jakarta.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerIncrementalReplicationTaskCommandProto;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DiffReportEntryProto;

/**
 * Incremental replication task command that will be sent to the jobworkers.
 */
public final class IncrementalReplicationTaskCommand {

  private final String fromSnapshot;
  private final String toSnapshot;
  private final String token;
  private final int pageSize;
  // TODO(BR): We might not need to send this since snapdiff should already be created before
  //  the task is sent to the jobworkers
  private final boolean forceFullDiff;
  private final boolean disableNativeDiff;

  @Nullable
  private final List<DiffReportEntryProto> retryDiffs;

  private IncrementalReplicationTaskCommand(String fromSnapshot, String toSnapshot, String token, int pageSize,
      boolean forceFullDiff, boolean disableNativeDiff, @Nullable List<DiffReportEntryProto> retryDiffs) {
    this.fromSnapshot = fromSnapshot;
    this.toSnapshot = toSnapshot;
    this.token = token;
    this.pageSize = pageSize;
    this.forceFullDiff = forceFullDiff;
    this.disableNativeDiff = disableNativeDiff;
    this.retryDiffs = retryDiffs;
  }

  public String getFromSnapshot() {
    return fromSnapshot;
  }

  public String getToSnapshot() {
    return toSnapshot;
  }

  public String getToken() {
    return token;
  }

  public int getPageSize() {
    return pageSize;
  }

  public boolean isForceFullDiff() {
    return forceFullDiff;
  }

  public boolean isDisableNativeDiff() {
    return disableNativeDiff;
  }

  /**
   * Builder for {@link IncrementalReplicationTaskCommand}.
   */
  public static class Builder {
    private String fromSnapshot;
    private String toSnapshot;
    private String token;
    private Integer pageSize;
    private Boolean forceFullDiff;
    private Boolean disableNativeDiff;

    private List<DiffReportEntryProto> retryDiffs;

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

    public Builder setToken(String token) {
      this.token = token;
      return this;
    }

    public Builder setPageSize(int pageSize) {
      this.pageSize = pageSize;
      return this;
    }

    public Builder setForceFullDiff(boolean forceFullDiff) {
      this.forceFullDiff = forceFullDiff;
      return this;
    }

    public Builder setDisableNativeDiff(boolean disableNativeDiff) {
      this.disableNativeDiff = disableNativeDiff;
      return this;
    }

    public Builder setRetryDiffs(List<DiffReportEntryProto> retryDiffs) {
      this.retryDiffs = retryDiffs;
      return this;
    }

    public IncrementalReplicationTaskCommand build() {
      Objects.requireNonNull(fromSnapshot);
      Objects.requireNonNull(toSnapshot);
      Objects.requireNonNull(token);
      Objects.requireNonNull(pageSize);
      Objects.requireNonNull(forceFullDiff);
      Objects.requireNonNull(disableNativeDiff);

      return new IncrementalReplicationTaskCommand(fromSnapshot, toSnapshot, token, pageSize,
          forceFullDiff, disableNativeDiff, retryDiffs);
    }
  }

  public JobworkerIncrementalReplicationTaskCommandProto getProto() {
    JobworkerIncrementalReplicationTaskCommandProto.Builder builder =
        JobworkerIncrementalReplicationTaskCommandProto.newBuilder()
            .setFromSnapshot(fromSnapshot)
            .setToSnapshot(toSnapshot)
            .setToken(token)
            .setPageSize(pageSize)
            .setForceFullDiff(forceFullDiff)
            .setDisableNativeDiff(disableNativeDiff);

    if (retryDiffs != null) {
      builder.addAllRetryDiffs(retryDiffs);
    }

    return builder.build();
  }
}
