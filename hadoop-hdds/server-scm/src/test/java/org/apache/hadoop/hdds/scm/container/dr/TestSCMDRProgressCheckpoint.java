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

package org.apache.hadoop.hdds.scm.container.dr;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.junit.jupiter.api.Test;

/**
 * Tests persisted DR progress checkpoint mapping.
 */
class TestSCMDRProgressCheckpoint {

  @Test
  void checkpointKeepsOnlyDurableProgressFields() {
    SCMDRProgressState progress = progress(
        DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED, "", "");

    SCMDRProgressCheckpoint checkpoint =
        SCMDRProgressCheckpoint.fromProgress(progress, 2000L, 3000L);

    assertThat(checkpoint.getContainerID()).isEqualTo(1L);
    assertThat(checkpoint.getAssignmentEpoch()).isEqualTo(2L);
    assertThat(checkpoint.getTargetDatanodeUuid()).isEqualTo(progress.getTargetDatanodeUuid());
    assertThat(checkpoint.getDurableBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(checkpoint.getSourceBlockCommitSequenceId()).isEqualTo(12L);
    assertThat(checkpoint.getOldestUnrecoveredPutBlockTime()).isEqualTo(100L);
    assertThat(checkpoint.getLastReportReceivedTime()).isEqualTo(2000L);
    assertThat(checkpoint.getCheckpointTime()).isEqualTo(3000L);
    assertThat(checkpoint.getLastDurableUpdateTime()).isEqualTo(1500L);
    assertThat(checkpoint.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.CAUGHT_UP_CLOSED);
  }

  @Test
  void fallbackRequiredMapsFailureCodeAndCapsMessage() {
    String longMessage = repeat('x', SCMDRProgressCheckpoint.MAX_MESSAGE_LENGTH + 7);
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP", longMessage),
            2000L, 3000L);

    assertThat(checkpoint.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED);
    assertThat(checkpoint.getFailureCode())
        .isEqualTo(SCMDRProgressCheckpoint.FailureCode.DELTA_GAP);
    assertThat(checkpoint.getFailureMessage())
        .hasSize(SCMDRProgressCheckpoint.MAX_MESSAGE_LENGTH);
  }

  @Test
  void blockUnavailableFallbackSurvivesCheckpointRoundTrip() {
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "BLOCK_UNAVAILABLE", "BLOCK_UNAVAILABLE"), 2000L, 3000L);

    SCMDRProgressCheckpoint restored = SCMDRProgressCheckpoint.fromProtobuf(checkpoint.toProtobuf());
    assertThat(restored.getStatus()).isEqualTo(SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED);
    assertThat(restored.getFailureCode().name()).isEqualTo("BLOCK_UNAVAILABLE");
  }

  @Test
  void fallbackWithZeroDurableBcsidIsNotUsableForRead() {
    SCMDRProgressState progress = progress(
        DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
        "DELTA_GAP", "delta history unavailable").toBuilder()
        .setDurableBlockCommitSequenceId(0L)
        .build();

    assertThat(progress.isUsableForRead()).isFalse();
    assertThat(SCMDRProgressCheckpoint.fromProgress(progress, 2000L, 3000L)
        .isUsableForRead()).isFalse();
  }

  @Test
  void fallbackWithDurablePrefixIsUsableForRead() {
    SCMDRProgressState progress = progress(
        DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
        "DELTA_GAP", "delta history unavailable");

    assertThat(progress.isUsableForRead()).isTrue();
    assertThat(SCMDRProgressCheckpoint.fromProgress(progress, 2000L, 3000L)
        .isUsableForRead()).isTrue();
  }

  @Test
  void inProgressWireStatusMapsToReplicatingCheckpointStatus() {
    assertThat(SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.STREAMING, "", ""),
         2000L, 3000L).getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.REPLICATING);
    assertThat(SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.CAUGHT_UP, "", ""),
         2000L, 3000L).getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.REPLICATING);
    assertThat(SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.NO_NEW_DELTAS, "", ""),
         2000L, 3000L).getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.REPLICATING);
  }

  @Test
  void reassignmentRequiredRemainsDurable() {
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED,
            "TARGET_CONTAINER_EXISTS", "target contains another container"),
        2000L, 3000L);

    assertThat(checkpoint.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.REASSIGNMENT_REQUIRED);
    assertThat(SCMDRProgressCheckpoint.fromProtobuf(checkpoint.toProtobuf())
        .getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.REASSIGNMENT_REQUIRED);
  }

  @Test
  void unknownWireStatusDoesNotBecomeDurableCheckpointStatus() {
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.UNKNOWN, "", ""),
         2000L, 3000L);

    assertThat(checkpoint.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.UNKNOWN);
    assertThat(checkpoint.toProtobuf().getStatus())
        .isEqualTo(SCMDRProtocol.SCMDRProgressCheckpointProto.Status
            .CHECKPOINT_STATUS_UNKNOWN);
  }

  @Test
  void withLastDurableUpdateTimeCopiesProgressState() {
    SCMDRProgressState original = progress(
        DRContainerReplicationReportProto.Status.STREAMING, "failure-code",
        "message");

    SCMDRProgressState updated = original.withLastDurableUpdateTime(2500L);

    assertProgressStateCopied(original, updated);
    assertThat(updated.getLastDurableUpdateTime()).isEqualTo(2500L);
    assertThat(updated.getLastCheckpointTime())
        .isEqualTo(original.getLastCheckpointTime());
  }

  @Test
  void withLastCheckpointTimeCopiesProgressState() {
    SCMDRProgressState original = progress(
        DRContainerReplicationReportProto.Status.STREAMING, "failure-code",
        "message");

    SCMDRProgressState updated = original.withLastCheckpointTime(2500L);

    assertProgressStateCopied(original, updated);
    assertThat(updated.getLastDurableUpdateTime())
        .isEqualTo(original.getLastDurableUpdateTime());
    assertThat(updated.getLastCheckpointTime()).isEqualTo(2500L);
  }

  @Test
  void checkpointToStringIncludesDiagnosticState() {
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED,
            "DELTA_GAP", "delta history unavailable"), 2000L, 3000L);

    assertThat(checkpoint.toString())
        .contains("containerID=1", "assignmentEpoch=2",
            "targetDatanodeUuid='" + checkpoint.getTargetDatanodeUuid() + "'", "status=FALLBACK_REQUIRED",
            "failureCode=DELTA_GAP",
            "failureMessage='delta history unavailable'");
  }

  @Test
  void progressToStringIncludesDiagnosticState() {
    SCMDRProgressState progress = progress(
        DRContainerReplicationReportProto.Status.STREAMING,
        "failure-code", "streaming message");

    assertThat(progress.toString())
        .contains("containerID=1", "assignmentEpoch=2",
            "durableBlockCommitSequenceId=12",
            "sourceBlockCommitSequenceId=12", "status=STREAMING",
            "failureCode='failure-code'", "message='streaming message'");
  }

  private static void assertProgressStateCopied(SCMDRProgressState original,
      SCMDRProgressState updated) {
    assertThat(updated.getContainerID()).isEqualTo(original.getContainerID());
    assertThat(updated.getAssignmentEpoch())
        .isEqualTo(original.getAssignmentEpoch());
    assertThat(updated.getDurableBlockCommitSequenceId())
        .isEqualTo(original.getDurableBlockCommitSequenceId());
    assertThat(updated.getSourceBlockCommitSequenceId())
        .isEqualTo(original.getSourceBlockCommitSequenceId());
    assertThat(updated.getLatestSourcePutBlockTime())
        .isEqualTo(original.getLatestSourcePutBlockTime());
    assertThat(updated.getOldestUnrecoveredPutBlockTime())
        .isEqualTo(original.getOldestUnrecoveredPutBlockTime());
    assertThat(updated.getActiveSourceUuid())
        .isEqualTo(original.getActiveSourceUuid());
    assertThat(updated.getLastFailedSourceUuid())
        .isEqualTo(original.getLastFailedSourceUuid());
    assertThat(updated.getFailureCode()).isEqualTo(original.getFailureCode());
    assertThat(updated.getBytesApplied()).isEqualTo(original.getBytesApplied());
    assertThat(updated.getBatchesApplied())
        .isEqualTo(original.getBatchesApplied());
    assertThat(updated.getReportTime()).isEqualTo(original.getReportTime());
    assertThat(updated.getStatus()).isEqualTo(original.getStatus());
    assertThat(updated.getMessage()).isEqualTo(original.getMessage());
  }

  private static SCMDRProgressState progress(
      DRContainerReplicationReportProto.Status status, String failureCode,
      String message) {
    return new SCMDRProgressState.Builder()
        .setContainerID(1L)
        .setAssignmentEpoch(2L)
        .setTargetDatanodeUuid(UUID.randomUUID().toString())
        .setDurableBlockCommitSequenceId(12L)
        .setSourceBlockCommitSequenceId(12L)
        .setLatestSourcePutBlockTime(1000L)
        .setOldestUnrecoveredPutBlockTime(100L)
        .setLastDurableUpdateTime(1500L)
        .setActiveSourceUuid("active-source")
        .setLastFailedSourceUuid("failed-source")
        .setFailureCode(failureCode)
        .setBytesApplied(500L)
        .setBatchesApplied(6L)
        .setReportTime(1100L)
        .setStatus(status)
        .setMessage(message)
        .setLastCheckpointTime(0L)
        .build();
  }

  private static String repeat(char value, int count) {
    StringBuilder builder = new StringBuilder(count);
    for (int i = 0; i < count; i++) {
      builder.append(value);
    }
    return builder.toString();
  }
}
