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

import java.io.IOException;
import java.util.Arrays;
import java.util.UUID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.junit.jupiter.api.Test;

class TestSCMDRPersistenceCodecs {

  @Test
  void assignmentCodecRoundTripsPersistedFields() throws IOException {
    DatanodeDetails sourceOne =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack1");
    DatanodeDetails sourceTwo =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc1/rack2");
    DatanodeDetails target =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(10L)
        .setAssignmentEpoch(7L)
        .setSourceDns(Arrays.asList(sourceOne, sourceTwo))
        .setTargetDn(target)
        .setSourceDataCenter("dc1")
        .setTargetDataCenter("dc2")
        .setSourceBlockCommitSequenceId(99L)
        .setState(SCMDRReplicationAssignment.State.PROMOTED)
        .setCreatedTime(1_000L)
        .setStateEnterTime(2_000L)
        .setPreviousState(SCMDRReplicationAssignment.State.PROMOTING)
        .setPreviousStateEnterTime(1_500L)
        .setUpdatedTime(2_100L)
        .setReassignmentCount(1)
        .build();
    Codec<SCMDRReplicationAssignment> codec =
        SCMDRReplicationAssignment.getCodec();
    SCMDRReplicationAssignment decoded =
        codec.fromPersistedFormat(codec.toPersistedFormat(assignment));

    assertThat(decoded.getContainerID()).isEqualTo(10L);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(7L);
    assertThat(decoded.getSourceDns()).hasSize(2);
    assertThat(decoded.getSourceDns().get(0).getID())
        .isEqualTo(sourceOne.getID());
    assertThat(decoded.getSourceDns().get(1).getID())
        .isEqualTo(sourceTwo.getID());
    assertThat(decoded.getTargetDn().getID()).isEqualTo(target.getID());
    assertThat(decoded.getSourceDataCenter()).isEqualTo("dc1");
    assertThat(decoded.getTargetDataCenter()).isEqualTo("dc2");
    assertThat(decoded.getSourceBlockCommitSequenceId()).isEqualTo(99L);
    assertThat(decoded.getState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTED);
    assertThat(decoded.getCreatedTime()).isEqualTo(1_000L);
    assertThat(decoded.getStateEnterTime()).isEqualTo(2_000L);
    assertThat(decoded.getPreviousState())
        .isEqualTo(SCMDRReplicationAssignment.State.PROMOTING);
    assertThat(decoded.getPreviousStateEnterTime()).isEqualTo(1_500L);
    assertThat(decoded.getUpdatedTime()).isEqualTo(2_100L);
    assertThat(decoded.getReassignmentCount()).isEqualTo(1);
  }

  @Test
  void progressCheckpointCodecRoundTripsPersistedFields()
      throws IOException {
    DatanodeDetails target =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), "/dc2/rack1");
    SCMDRProgressState progress = SCMDRProgressState.fromReport(
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(22L)
            .setSource(MockDatanodeDetails.randomDatanodeDetails()
                .getProtoBufMessage())
            .setTarget(target.getProtoBufMessage())
            .setAssignmentEpoch(5L)
            .setDurableBlockCommitSequenceId(91L)
            .setSourceBlockCommitSequenceId(101L)
            .setOldestUnrecoveredPutBlockTime(3_000L)
            .setLastDurableUpdateTime(4_000L)
            .setReportTime(4_500L)
            .setStatus(DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED)
            .setFailureCode("DELTA_GAP")
            .setMessage("delta history unavailable")
            .build(), 0L);
    SCMDRProgressCheckpoint checkpoint =
        SCMDRProgressCheckpoint.fromProgress(progress, 5_000L, 6_000L);

    Codec<SCMDRProgressCheckpoint> codec =
        SCMDRProgressCheckpoint.getCodec();
    SCMDRProgressCheckpoint decoded =
        codec.fromPersistedFormat(codec.toPersistedFormat(checkpoint));

    assertThat(decoded.getContainerID()).isEqualTo(22L);
    assertThat(decoded.getAssignmentEpoch()).isEqualTo(5L);
    assertThat(decoded.getTargetDatanodeUuid())
        .isEqualTo(target.getUuidString());
    assertThat(decoded.getDurableBlockCommitSequenceId()).isEqualTo(91L);
    assertThat(decoded.getSourceBlockCommitSequenceId()).isEqualTo(101L);
    assertThat(decoded.getOldestUnrecoveredPutBlockTime()).isEqualTo(3_000L);
    assertThat(decoded.getLastReportReceivedTime()).isEqualTo(5_000L);
    assertThat(decoded.getCheckpointTime()).isEqualTo(6_000L);
    assertThat(decoded.getLastDurableUpdateTime()).isEqualTo(4_000L);
    assertThat(decoded.getStatus())
        .isEqualTo(SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED);
    assertThat(decoded.getFailureCode())
        .isEqualTo(SCMDRProgressCheckpoint.FailureCode.DELTA_GAP);
    assertThat(decoded.getFailureMessage())
        .isEqualTo("delta history unavailable");
  }
}
