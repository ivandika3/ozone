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

package org.apache.hadoop.ozone.container.replication;

import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.ozone.container.dr.DRBlockDeltaRecord;

/**
 * Source-side result for an incremental DR delta pull.
 */
public final class DRDeltaSourceResult {
  private final DRContainerDeltaResponseProto.Status status;
  private final String statusReason;
  private final ContainerProtos.ContainerDataProto.State sourceContainerState;
  private final long sourceBlockCommitSequenceId;
  private final long sourceFinalBlockCommitSequenceId;
  private final long oldestAvailableDeltaBlockCommitSequenceId;
  private final List<DRBlockDeltaRecord> records;

  private DRDeltaSourceResult(DRContainerDeltaResponseProto.Status status,
      String statusReason,
      ContainerProtos.ContainerDataProto.State sourceContainerState,
      long sourceBlockCommitSequenceId,
      long sourceFinalBlockCommitSequenceId,
      long oldestAvailableDeltaBlockCommitSequenceId,
      List<DRBlockDeltaRecord> records) {
    this.status = status;
    this.statusReason = statusReason == null ? "" : statusReason;
    this.sourceContainerState = sourceContainerState;
    this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
    this.sourceFinalBlockCommitSequenceId =
        sourceFinalBlockCommitSequenceId;
    this.oldestAvailableDeltaBlockCommitSequenceId =
        oldestAvailableDeltaBlockCommitSequenceId;
    this.records = records == null ? Collections.emptyList() :
        Collections.unmodifiableList(records);
  }

  public static DRDeltaSourceResult ok(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId,
      List<DRBlockDeltaRecord> records, long oldestAvailable) {
    return ok(state, sourceBcsId, finalBcsId(state, sourceBcsId), records,
        oldestAvailable);
  }

  public static DRDeltaSourceResult ok(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId,
      long sourceFinalBcsId, List<DRBlockDeltaRecord> records,
      long oldestAvailable) {
    return new DRDeltaSourceResult(
        DRContainerDeltaResponseProto.Status.DR_DELTA_OK, "", state,
        sourceBcsId, sourceFinalBcsId, oldestAvailable,
        records);
  }

  public static DRDeltaSourceResult noNewDeltas(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId) {
    return noNewDeltas(state, sourceBcsId, finalBcsId(state, sourceBcsId));
  }

  public static DRDeltaSourceResult noNewDeltas(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId,
      long sourceFinalBcsId) {
    return new DRDeltaSourceResult(
        DRContainerDeltaResponseProto.Status.DR_DELTA_NO_NEW_DELTAS, "",
        state, sourceBcsId, sourceFinalBcsId, 0L,
        Collections.emptyList());
  }

  public static DRDeltaSourceResult containerNotFound(String reason) {
    return new DRDeltaSourceResult(
        DRContainerDeltaResponseProto.Status.DR_DELTA_CONTAINER_NOT_FOUND,
        reason, ContainerProtos.ContainerDataProto.State.UNHEALTHY, 0L, 0L,
        0L, Collections.emptyList());
  }

  public static DRDeltaSourceResult deltaTableUnavailable(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId,
      String reason) {
    return new DRDeltaSourceResult(
        DRContainerDeltaResponseProto.Status.DR_DELTA_TABLE_UNAVAILABLE,
        reason, state, sourceBcsId, finalBcsId(state, sourceBcsId), 0L,
        Collections.emptyList());
  }

  public static DRDeltaSourceResult deltaGap(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId,
      long oldestAvailable, String reason) {
    return deltaGap(state, sourceBcsId, finalBcsId(state, sourceBcsId),
        oldestAvailable, reason);
  }

  public static DRDeltaSourceResult deltaGap(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId,
      long sourceFinalBcsId, long oldestAvailable, String reason) {
    return new DRDeltaSourceResult(
        DRContainerDeltaResponseProto.Status.DR_DELTA_GAP, reason, state,
        sourceBcsId, sourceFinalBcsId, oldestAvailable,
        Collections.emptyList());
  }

  public DRContainerDeltaResponseProto.Status getStatus() {
    return status;
  }

  public String getStatusReason() {
    return statusReason;
  }

  public ContainerProtos.ContainerDataProto.State getSourceContainerState() {
    return sourceContainerState;
  }

  public long getSourceBlockCommitSequenceId() {
    return sourceBlockCommitSequenceId;
  }

  public long getSourceFinalBlockCommitSequenceId() {
    return sourceFinalBlockCommitSequenceId;
  }

  public long getOldestAvailableDeltaBlockCommitSequenceId() {
    return oldestAvailableDeltaBlockCommitSequenceId;
  }

  public List<DRBlockDeltaRecord> getRecords() {
    return records;
  }

  private static long finalBcsId(
      ContainerProtos.ContainerDataProto.State state, long sourceBcsId) {
    return state == ContainerProtos.ContainerDataProto.State.CLOSED ?
        sourceBcsId : 0L;
  }
}
