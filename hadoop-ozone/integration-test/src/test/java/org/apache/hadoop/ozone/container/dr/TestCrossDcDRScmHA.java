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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.client.io.KeyOutputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.tag.Slow;
import org.junit.jupiter.api.Test;

@Slow("HDDS-18228")
class TestCrossDcDRScmHA extends CrossDcDRReplicationPipelineTestBase {

  @Test
  void clientWriteToSourcePipelineReplicatesDataToHostDc()
      throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE);
    byte[] record = "written-during-scm-restart".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    List<Long> localIDs;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-e2e", initial.length,
        ReplicationType.RATIS, ReplicationFactor.THREE, new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(initial);

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      // After HDDS-10804, the REPLICATION port will not exist in OmKeyLocationInfo.getPipeline().
      // So when we call allocateOpenContainerAssignment directly, it might cause replication to
      // not work. To fix it, we need to use the Pipeline object from the SCM itself.
      Pipeline sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();

      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);
      waitForFullBlockDelta(cluster, sourceDns, containerID);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      int bytesWrittenBeforeRestart = writer.getWrittenByteCount();
      rollingRestartSCMs(cluster, sourceDns, containerID);
      writer.awaitWriteAfter(bytesWrittenBeforeRestart);
      writer.close();
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
      assertThat(sourceBcsId).isGreaterThan(0L);
      localIDs = new ArrayList<>();
      for (OmKeyLocationInfo keyLocation : keyOutputStream
          .getLocationInfoList()) {
        localIDs.add(keyLocation.getLocalID());
      }
    }
    waitForFullBlockDeltaWhileContainerOpen(cluster, sourceDns, containerID);
    closeContainerIfOpen(cluster, containerID);

    GenericTestUtils.waitFor(() -> hostReplicaAtBcsId(cluster, sourceDns,
        containerID, sourceBcsId) != null, 500, 60_000);
    Container<?> hostReplica = hostReplicaAtBcsId(cluster, sourceDns,
        containerID, sourceBcsId);
    assertThat(hostReplica).isNotNull();
    assertThat(hostReplica.getContainerData().getBlockCommitSequenceId())
        .isGreaterThanOrEqualTo(sourceBcsId);
    assertThat(hostReplica.getContainerData().getBytesUsed())
        .isGreaterThan(0L);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    Container<?> closedHostReplica = hostReplicaClosedAtBcsId(cluster,
        sourceDns, containerID, sourceBcsId);
    assertThat(closedHostReplica).isNotNull();
    assertThat(closedHostReplica.getContainerState())
        .isEqualTo(ContainerProtos.ContainerDataProto.State.CLOSED);
    assertThat(closedHostReplica.getContainerData().isDrReplica()).isFalse();
    assertHostBlockDataMatchesSource(cluster, sourceDns, closedHostReplica,
        containerID, localIDs);
    waitForDRStateCleanup(cluster, sourceDns, containerID);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-e2e", concatenate(initial, writer.getWrittenData()));
  }

  @Test
  void scmLeadershipChangeDoesNotReassignActiveAssignment()
      throws Exception {
    byte[] data = "leadership-change-no-reassignment".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    SCMDRReplicationAssignment originalAssignment;
    StorageContainerManager newLeader;
    try (OzoneOutputStream key = bucket.createKey("dr-leadership-e2e", 0,
        ReplicationType.RATIS, ReplicationFactor.THREE, new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(data);
      keyOutputStream.hsync();

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      sourceDns = location.getPipeline().getNodes();
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);
      StorageContainerManager oldLeader = cluster.getScmLeader();
      originalAssignment = oldLeader.getScmDRReplicationManager()
          .getAssignment(containerID);
      assertThat(originalAssignment).isNotNull();

      newLeader = transferLeadershipToFollower(cluster, oldLeader);
      GenericTestUtils.waitFor(() ->
          hasLoadedDRAssignmentAndProgressCheckpoint(newLeader, containerID),
          500, 60_000);
      waitPastUnresponsiveTimeout(cluster);

      SCMDRReplicationAssignment afterLeadershipChange =
          newLeader.getScmDRReplicationManager().getAssignment(containerID);
      assertThat(afterLeadershipChange).isNotNull();
      assertThat(afterLeadershipChange.getAssignmentEpoch())
          .isEqualTo(originalAssignment.getAssignmentEpoch());
      assertThat(afterLeadershipChange.getTargetDn())
          .isEqualTo(originalAssignment.getTargetDn());

      cluster.getStorageContainerLocationClient()
          .closeContainer(containerID);
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
      assertThat(sourceBcsId).isGreaterThan(0L);
    }

    GenericTestUtils.waitFor(() -> hostReplicaAtBcsId(cluster, sourceDns,
        containerID, sourceBcsId) != null, 500, 60_000);
    Container<?> hostReplica = hostReplicaAtBcsId(cluster, sourceDns,
        containerID, sourceBcsId);
    assertThat(hostReplica).isNotNull();
    assertThat(hostReplica.getContainerData().getBlockCommitSequenceId())
        .isGreaterThanOrEqualTo(sourceBcsId);
    assertThat(hostReplica.getContainerData().getBytesUsed())
        .isEqualTo(data.length);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    Container<?> closedHostReplica = hostReplicaClosedAtBcsId(cluster,
        sourceDns, containerID, sourceBcsId);
    assertThat(closedHostReplica).isNotNull();
    assertThat(closedHostReplica.getContainerData().isDrReplica()).isFalse();
    waitForDRStateCleanup(cluster, sourceDns, containerID);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-leadership-e2e", data);
  }

}
