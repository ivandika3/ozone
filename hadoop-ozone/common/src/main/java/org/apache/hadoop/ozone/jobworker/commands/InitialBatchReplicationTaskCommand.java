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
import org.apache.hadoop.hdds.protocol.jobworker.proto.JobworkerServiceProtocolProtos.JobworkerInitialBatchReplicationTaskCommandProto;

/**
 * Initial batch replication task command that will be sent to the jobworker.
 */
public final class InitialBatchReplicationTaskCommand {
  private final String sourceSnapshot;
  private final String snapshotKeyPrefix;
  private final String startKey;
  private final Integer numOfEntries;

  @Nullable
  private final List<String> retryKeys;

  private InitialBatchReplicationTaskCommand(String sourceSnapshot, String snapshotKeyPrefix,
      String startKey, Integer numOfEntries, @Nullable List<String> retryKeys) {
    this.sourceSnapshot = sourceSnapshot;
    this.snapshotKeyPrefix = snapshotKeyPrefix;
    this.startKey = startKey;
    this.numOfEntries = numOfEntries;
    this.retryKeys = retryKeys;
  }

  public String getSourceSnapshot() {
    return sourceSnapshot;
  }

  public String getSnapshotKeyPrefix() {
    return snapshotKeyPrefix;
  }

  public String getStartKey() {
    return startKey;
  }

  public Integer getNumOfEntries() {
    return numOfEntries;
  }

  /**
   * Builder for {@link InitialBatchReplicationTaskCommand}.
   */
  public static class Builder {
    private String sourceSnapshot;
    private String snapshotKeyPrefix;
    private String startKey;
    private Integer numOfEntries;
    private List<String> retryKeys;

    public Builder() {
    }

    public Builder setSourceSnapshot(String sourceSnapshot) {
      this.sourceSnapshot = sourceSnapshot;
      return this;
    }

    public Builder setSnapshotKeyPrefix(String keyPrefix) {
      this.snapshotKeyPrefix = keyPrefix;
      return this;
    }

    public Builder setStartKey(String startKey) {
      this.startKey = startKey;
      return this;
    }

    public Builder setNumOfEntries(int numOfEntries) {
      this.numOfEntries = numOfEntries;
      return this;
    }

    public Builder setRetryKeys(List<String> retryKeys) {
      this.retryKeys = retryKeys;
      return this;
    }

    public InitialBatchReplicationTaskCommand build() {
      Objects.requireNonNull(sourceSnapshot);
      Objects.requireNonNull(snapshotKeyPrefix);
      Objects.requireNonNull(startKey);
      Objects.requireNonNull(numOfEntries);

      return new InitialBatchReplicationTaskCommand(sourceSnapshot, snapshotKeyPrefix, startKey, numOfEntries,
          retryKeys);
    }
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    InitialBatchReplicationTaskCommand that = (InitialBatchReplicationTaskCommand) o;
    return Objects.equals(sourceSnapshot, that.sourceSnapshot) &&
        Objects.equals(snapshotKeyPrefix, that.snapshotKeyPrefix) &&
        Objects.equals(startKey, that.startKey) && Objects.equals(numOfEntries, that.numOfEntries) &&
        Objects.equals(retryKeys, that.retryKeys);
  }

  @Override
  public int hashCode() {
    return Objects.hash(sourceSnapshot, snapshotKeyPrefix, startKey, numOfEntries, retryKeys);
  }

  public JobworkerInitialBatchReplicationTaskCommandProto getProto() {
    JobworkerInitialBatchReplicationTaskCommandProto.Builder builder =
        JobworkerInitialBatchReplicationTaskCommandProto
        .newBuilder()
        .setSourceSnapshot(sourceSnapshot)
        .setSnapshotKeyPrefix(snapshotKeyPrefix)
        .setStartKey(startKey)
        .setNumOfEntries(numOfEntries);
    if (retryKeys != null) {
      builder.addAllRetryKeys(retryKeys);
    }
    return builder.build();
  }
}
