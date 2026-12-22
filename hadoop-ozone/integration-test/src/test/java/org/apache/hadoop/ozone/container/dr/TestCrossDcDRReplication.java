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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.client.io.KeyDataStreamOutput;
import org.apache.hadoop.ozone.client.io.KeyOutputStream;
import org.apache.hadoop.ozone.client.io.OzoneDataStreamOutput;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.tag.Slow;
import org.junit.jupiter.api.Test;

@Slow("HDDS-18228")
class TestCrossDcDRReplication
    extends CrossDcDRReplicationPipelineTestBase {

  @Test
  void multiBlockClientWriteReplicatesDataToHostDc()
      throws Exception {
    byte[] data = fixedLengthData(2 * BLOCK_SIZE);
    Map<Long, List<DatanodeDetails>> sourceDnsByContainer = new HashMap<>();
    Map<Long, List<Long>> expectedLocalIDsByContainer = new HashMap<>();
    Map<Long, Long> sourceBcsIds = new HashMap<>();
    try (OzoneOutputStream key = bucket.createKey("dr-multiblock-e2e",
        data.length, ReplicationType.RATIS, ReplicationFactor.THREE,
        new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(data);

      List<OmKeyLocationInfo> locations =
          keyOutputStream.getLocationInfoList();
      assertThat(locations).hasSizeGreaterThan(1);
      for (OmKeyLocationInfo location : locations) {
        sourceDnsByContainer.putIfAbsent(location.getContainerID(),
            location.getPipeline().getNodes());
        expectedLocalIDsByContainer.computeIfAbsent(
            location.getContainerID(), ignored -> new ArrayList<>())
            .add(location.getLocalID());
      }
      key.close();

      for (Map.Entry<Long, List<DatanodeDetails>> entry :
          sourceDnsByContainer.entrySet()) {
        long containerID = entry.getKey();
        List<DatanodeDetails> sourceDns = entry.getValue();
        GenericTestUtils.waitFor(() ->
            hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
            500, 60_000);
        long sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
        assertThat(sourceBcsId).isGreaterThan(0L);
        sourceBcsIds.put(containerID, sourceBcsId);
        waitForLocalIDsInSourceDeltas(cluster, sourceDns, containerID,
            expectedLocalIDsByContainer.get(containerID).size());
      }
    }
    assertThat(expectedLocalIDsByContainer.values().stream()
        .mapToInt(List::size).sum()).isGreaterThan(1);

    for (Long containerID : sourceDnsByContainer.keySet()) {
      cluster.getStorageContainerLocationClient().closeContainer(containerID);
    }
    for (Map.Entry<Long, List<DatanodeDetails>> entry :
        sourceDnsByContainer.entrySet()) {
      long containerID = entry.getKey();
      waitForHostReplicaPromotion(cluster, entry.getValue(), containerID,
          sourceBcsIds.get(containerID));
      Container<?> closedHostReplica = hostReplicaClosedAtBcsId(cluster,
          entry.getValue(), containerID, sourceBcsIds.get(containerID));
      assertThat(closedHostReplica).isNotNull();
      assertHostBlockDataMatchesSource(cluster, entry.getValue(),
          closedHostReplica, containerID,
          expectedLocalIDsByContainer.get(containerID));
    }
    shutdownDatanodes(cluster, uniqueDatanodes(sourceDnsByContainer));
    assertKeyContent("dr-multiblock-e2e", data);
  }

  @Test
  void streamingClientWriteReplicatesDataToHostDc() throws Exception {
    byte[] data = "replicated-through-dr-streaming-write".getBytes(
        StandardCharsets.UTF_8);
    ReplicationConfig replicationConfig =
        ReplicationConfig.fromTypeAndFactor(ReplicationType.RATIS,
            ReplicationFactor.THREE);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    try (OzoneDataStreamOutput key = bucket.createStreamKey("dr-stream-e2e",
        data.length, replicationConfig, new HashMap<>())) {
      key.write(ByteBuffer.wrap(data));
      key.flush();

      KeyDataStreamOutput keyOutputStream =
          (KeyDataStreamOutput)key.getByteBufStreamOutput();
      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      sourceDns = location.getPipeline().getNodes();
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
  }

  @Test
  void clientReadPipelineOrdersSourceReplicasBeforeDrReplica()
      throws Exception {
    byte[] data = "dr-read-pipeline-ordering".getBytes(
        StandardCharsets.UTF_8);
    String keyName = "dr-read-ordering";
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    try (OzoneOutputStream key = bucket.createKey(keyName, 0,
        ReplicationType.RATIS, ReplicationFactor.THREE, new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(data);
      keyOutputStream.hsync();

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      sourceDns = location.getPipeline().getNodesInOrder();
      key.close();
    }

    GenericTestUtils.waitFor(() ->
        hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
        500, 60_000);
    sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    assertThat(sourceBcsId).isGreaterThan(0L);
    GenericTestUtils.waitFor(() -> hostReplicaAtBcsId(cluster, sourceDns,
        containerID, sourceBcsId) != null, 500, 60_000);
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        triggerHeartbeats(cluster);
        try {
          pendingState.set(describeReadPipelineState(containerID, sourceDns));
          return readPipelineHasDrFallback(containerID, sourceDns);
        } catch (IOException e) {
          pendingState.set(e.toString());
          return false;
        }
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Read pipeline did not include DR fallback " +
          "for container " + containerID + ": " + pendingState.get(), e);
    }
    assertReadPipelineOrdersDrFallbackLast(containerID, sourceDns);
    GenericTestUtils.waitFor(() -> {
      try {
        return clientReadPipelineHasDrFallback(keyName, sourceDns);
      } catch (IOException e) {
        return false;
      }
    }, 500, 60_000);
    assertClientReadPipelineOrdersDrFallbackLast(keyName, sourceDns);
  }

  @Test
  void activeDrAssignmentDoesNotCreateNormalHostDcReplica()
      throws Exception {
    byte[] data = "dr-owned-host-placement".getBytes(StandardCharsets.UTF_8);
    long containerID;
    List<DatanodeDetails> sourceDns;
    try (OzoneOutputStream key = bucket.createKey("dr-no-duplicate-host",
        0, ReplicationType.RATIS, ReplicationFactor.THREE,
        new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(data);
      keyOutputStream.hsync();

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      sourceDns = location.getPipeline().getNodes();

      GenericTestUtils.waitFor(() -> {
        Container<?> hostReplica = hostReplica(cluster, sourceDns,
            containerID);
        return hostReplica != null &&
            hostReplica.getContainerData().isDrReplica();
      }, 500, 60_000);
      cluster.getStorageContainerLocationClient().closeContainer(containerID);
      key.close();
    }

    GenericTestUtils.waitFor(() -> {
      triggerHeartbeats(cluster);
      StorageContainerManager leader = cluster.getScmLeader();
      SCMDRReplicationAssignment assignment = leader
          .getScmDRReplicationManager().getAssignment(containerID);
      return assignment != null &&
          assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED;
    }, 500, 60_000);

    long deadline = System.currentTimeMillis() + 10_000L;
    while (System.currentTimeMillis() < deadline) {
      triggerHeartbeats(cluster);
      StorageContainerManager leader = cluster.getScmLeader();
      SCMDRReplicationAssignment assignment = leader
          .getScmDRReplicationManager().getAssignment(containerID);
      if (assignment == null ||
          assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
        break;
      }
      assertThat(normalHostReplicaCount(cluster, sourceDns, containerID))
          .isEqualTo(0);
      Thread.sleep(500);
    }
  }

}
