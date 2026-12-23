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
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.HddsDatanodeService;
import org.apache.hadoop.ozone.client.io.KeyOutputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.transport.server.ratis.XceiverServerRatis;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.tag.Slow;
import org.apache.ratis.protocol.RaftGroupId;
import org.junit.jupiter.api.Test;

@Slow("HDDS-18228")
class TestCrossDcDRFailureRecovery
    extends CrossDcDRReplicationPipelineTestBase {

  @Test
  void rollingSourceDatanodeRestartsReplicateClosedKey() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE);
    byte[] record = "written-during-source-dn-restart".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    Pipeline sourcePipeline;
    ContinuousKeyWriter writer;
    Map<Long, List<DatanodeDetails>> sourceDnsByContainer = new HashMap<>();
    try (OzoneOutputStream key = bucket.createKey("dr-rolling-source-dn",
        initial.length, ReplicationType.RATIS, ReplicationFactor.THREE,
        new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(initial);

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      for (DatanodeDetails sourceDn : sourceDns) {
        int bytesWrittenBeforeRestart = writer.getWrittenByteCount();
        cluster.restartHddsDatanode(sourceDn, false);
        waitForDatanodeToBeHealthy(cluster, sourceDn, 60_000);
        GenericTestUtils.waitFor(
            () -> dnContainer(cluster, sourceDn, containerID) != null,
            100, 60_000);
        writer.awaitWriteAfter(bytesWrittenBeforeRestart);
      }
      writer.close();
      waitForFullBlockDelta(cluster, sourceDns, containerID);
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
      for (OmKeyLocationInfo keyLocation : keyOutputStream.getLocationInfoList()) {
        sourceDnsByContainer.putIfAbsent(keyLocation.getContainerID(), keyLocation.getPipeline().getNodes());
      }
    }

    waitForSourcePipelineLeader(sourcePipeline);
    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    // A source datanode restart can make the client continue the key in a block of another DR container.
    sourceDnsByContainer.put(containerID, sourceDns);
    for (Map.Entry<Long, List<DatanodeDetails>> entry : sourceDnsByContainer.entrySet()) {
      if (entry.getKey() != containerID) {
        closeContainerIfOpen(cluster, entry.getKey());
        waitForSourceReplicasClosed(cluster, entry.getValue(), entry.getKey());
        waitForHostReplicaPromotion(cluster, entry.getValue(), entry.getKey(),
            minSourceBcsId(cluster, entry.getValue(), entry.getKey()));
      }
    }
    shutdownDatanodes(cluster, uniqueDatanodes(sourceDnsByContainer));
    assertKeyContent("dr-rolling-source-dn",
        concatenate(initial, writer.getWrittenData()));
  }

  private void waitForSourcePipelineLeader(Pipeline sourcePipeline)
      throws TimeoutException, InterruptedException {
    RaftGroupId groupId =
        RaftGroupId.valueOf(sourcePipeline.getId().getId());
    GenericTestUtils.waitFor(
        () -> isSourcePipelineLeaderReady(sourcePipeline, groupId),
        100, 60_000);
  }

  private boolean isSourcePipelineLeaderReady(Pipeline sourcePipeline,
      RaftGroupId groupId) {
    for (HddsDatanodeService service : cluster.getHddsDatanodes()) {
      boolean isSourceDatanode = sourcePipeline.getNodes().stream()
          .anyMatch(sourceDn -> sourceDn.getID()
              .equals(service.getDatanodeDetails().getID()));
      if (!isSourceDatanode) {
        continue;
      }
      XceiverServerRatis server =
          (XceiverServerRatis) service.getDatanodeStateMachine()
              .getContainer().getWriteChannel();
      try {
        if (server.getServer().getDivision(groupId).getInfo().isLeaderReady()) {
          return true;
        }
      } catch (IOException ignored) {
        // The Ratis group can be temporarily unavailable during leader election.
      }
    }
    return false;
  }

  @Test
  void hostDcFailureCatchesUpClosedKey() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE);
    byte[] record = "written-during-host-dc-failure".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    List<DatanodeDetails> hostDns;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-host-dc-failure",
        initial.length, ReplicationType.RATIS, ReplicationFactor.THREE,
        new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(initial);
      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      Pipeline sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();
      hostDns = hostDatanodes(cluster, sourceDns);
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      int bytesWrittenBeforeHostFailure = writer.getWrittenByteCount();
      shutdownDatanodes(cluster, hostDns);
      waitPastUnresponsiveTimeout(cluster);
      writer.awaitWriteAfter(bytesWrittenBeforeHostFailure);
      writer.close();
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    }

    restartDatanodes(cluster, hostDns);
    waitForFullBlockDelta(cluster, sourceDns, containerID);
    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-host-dc-failure",
        concatenate(initial, writer.getWrittenData()));
  }

  @Test
  void sourceDcFailureDoesNotPromoteLaggingHostReplica() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE);
    byte[] record = "written-before-source-dc-failure".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    List<DatanodeDetails> hostDns;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-source-dc-failure",
        initial.length, ReplicationType.RATIS, ReplicationFactor.THREE,
        new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(initial);
      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      Pipeline sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();
      hostDns = hostDatanodes(cluster, sourceDns);
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);

      // Write should not be blocked even if the host DC is down
      shutdownDatanodes(cluster, hostDns);
      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      writer.close();
      waitForFullBlockDelta(cluster, sourceDns, containerID);
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    }

    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForSourceReplicasClosed(cluster, sourceDns, containerID);
    shutdownDatanodes(cluster, sourceDns);
    restartDatanodes(cluster, hostDns);
    waitPastUnresponsiveTimeout(cluster);
    assertThat(hostReplicas(cluster, sourceDns, containerID)).noneMatch(
        replica -> !replica.getContainerData().isDrReplica());

    restartDatanodes(cluster, sourceDns);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    waitForNormalHostReplicaInScm(cluster, hostDns, containerID,
        sourceBcsId);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-source-dc-failure",
        concatenate(initial, writer.getWrittenData()));
  }

  @Test
  void clientReadsActiveDrReplicaWhenSourceDatanodesAreDown()
      throws Exception {
    byte[] data = "read-active-dr-after-source-dc-down".getBytes(
        StandardCharsets.UTF_8);
    String keyName = "active-dr-source-down";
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
      sourceDns = location.getPipeline().getNodes();
    }

    sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    assertThat(sourceBcsId).isGreaterThan(0L);
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        Container<?> hostReplica = hostReplicaAtBcsId(cluster, sourceDns,
            containerID, sourceBcsId);
        try {
          pendingState.set(describeActiveDrReplicaState(cluster, sourceDns,
              containerID, sourceBcsId, hostReplica));
        } catch (IOException e) {
          pendingState.set("Unable to inspect DR state: " + e);
        }
        return hostReplica != null &&
            hostReplica.getContainerData().isDrReplica();
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Host replica did not become an active DR " +
          "replica for container " + containerID + ": " +
          pendingState.get(), e);
    }
    Container<?> hostReplica = hostReplicaAtBcsId(cluster, sourceDns,
        containerID, sourceBcsId);
    assertThat(hostReplica).isNotNull();
    assertThat(hostReplica.getContainerData().isDrReplica()).isTrue();

    GenericTestUtils.waitFor(() -> {
      triggerHeartbeats(cluster);
      try {
        return readPipelineHasDrFallback(containerID, sourceDns) &&
            clientReadPipelineHasDrFallback(keyName, sourceDns);
      } catch (IOException e) {
        return false;
      }
    }, 500, 60_000);
    assertReadPipelineOrdersDrFallbackLast(containerID, sourceDns);
    assertClientReadPipelineOrdersDrFallbackLast(keyName, sourceDns);

    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent(keyName, data);
  }

  @Test
  void closedSourceEmptyTargetFallsBackToFullCopy() throws Exception {
    byte[] data = "fallback-full-copy-dr".getBytes(StandardCharsets.UTF_8);
    clearDRHostMap(cluster);

    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    Pipeline sourcePipeline;
    try (OzoneOutputStream key = bucket.createKey("dr-fallback-e2e", 0,
        ReplicationType.RATIS, ReplicationFactor.THREE, new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(data);
      keyOutputStream.hsync();

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      // After HDDS-10804, the REPLICATION port will not exist in OmKeyLocationInfo.getPipeline().
      // So when we call allocateOpenContainerAssignment directly, it might cause replication to
      // not work. To fix it, we need to use the Pipeline object from the SCM itself.
      sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();
    }

    assertThat(hasDRAssignmentAndProgressCheckpoint(cluster, containerID))
        .isFalse();
    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForSourceReplicasClosed(cluster, sourceDns, containerID);
    sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    assertThat(sourceBcsId).isGreaterThan(0L);
    assertThat(hostReplica(cluster, sourceDns, containerID)).isNull();
    deleteSourceDeltaTables(cluster, sourceDns, containerID);
    assertThat(pendingSourceDeltaTablesCleanup(cluster, sourceDns,
        containerID)).isNull();

    configureDRHostMap(cluster);
    StorageContainerManager leader = cluster.getScmLeader();
    ContainerInfo containerInfo = leader.getContainerManager()
        .getContainer(ContainerID.valueOf(containerID));
    SCMDRReplicationAssignment assignment = leader.getScmDRReplicationManager()
        .allocateOpenContainerAssignment(containerInfo, sourcePipeline);
    assertThat(assignment).isNotNull();

    waitForFallbackCopyPending(cluster, containerID);
    GenericTestUtils.waitFor(() -> {
      triggerHeartbeats(cluster);
      Container<?> hostReplica = hostReplicaClosedAtBcsId(cluster, sourceDns,
          containerID, sourceBcsId);
      return hostReplica != null &&
          !hostReplica.getContainerData().isDrReplica();
    }, 500, 60_000);
    Container<?> hostReplica = hostReplicaClosedAtBcsId(cluster, sourceDns, containerID, sourceBcsId);
    assertThat(hostReplica).isNotNull();
    assertThat(hostReplica.getContainerData().isDrReplica()).isFalse();
    waitForDRStateCleanup(cluster, sourceDns, containerID);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-fallback-e2e", data);
  }

  @Test
  void unhealthyPromotingTargetIsReassignedAndPromoted() throws Exception {
    byte[] data = fixedLengthData(BLOCK_SIZE);
    String keyName = "dr-promoting-target-reassignment";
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
      Pipeline sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();
      waitForFullBlockDelta(cluster, sourceDns, containerID);
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
      GenericTestUtils.waitFor(() -> {
        Container<?> hostReplica = hostReplicaAtBcsId(cluster, sourceDns,
            containerID, sourceBcsId);
        return hostReplica != null &&
            hostReplica.getContainerData().isDrReplica();
      }, 100, 60_000);
    }

    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    SCMDRReplicationAssignment promoting = waitForAssignmentState(containerID,
        SCMDRReplicationAssignment.State.PROMOTING);
    shutdownDatanodes(cluster,
        Collections.singletonList(promoting.getTargetDn()));

    waitForDatanodeToBeUnhealthy(promoting.getTargetDn());
    waitPastUnresponsiveTimeout(cluster);
    SCMDRReplicationAssignment replacement = waitForReplacement(promoting);
    assertThat(replacement.getReassignmentCount())
        .isEqualTo(promoting.getReassignmentCount() + 1);

    waitForHostDatanodePromotion(cluster, replacement.getTargetDn(),
        containerID, sourceBcsId);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent(keyName, data);
  }

  @Test
  void unhealthyFallbackTargetIsReassignedAndCopied() throws Exception {
    byte[] data = fixedLengthData(BLOCK_SIZE / 2);
    String keyName = "dr-fallback-target-reassignment";
    clearDRHostMap(cluster);

    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    Pipeline sourcePipeline;
    try (OzoneOutputStream key = bucket.createKey(keyName, 0,
        ReplicationType.RATIS, ReplicationFactor.THREE, new HashMap<>())) {
      KeyOutputStream keyOutputStream =
          (KeyOutputStream)key.getOutputStream();
      key.write(data);
      keyOutputStream.hsync();

      OmKeyLocationInfo location =
          keyOutputStream.getLocationInfoList().get(0);
      containerID = location.getContainerID();
      sourcePipeline = cluster.getScmLeader().getPipelineManager()
          .getPipeline(location.getPipeline().getId());
      sourceDns = sourcePipeline.getNodes();
    }

    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForSourceReplicasClosed(cluster, sourceDns, containerID);
    sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    deleteSourceDeltaTables(cluster, sourceDns, containerID);

    configureDRHostMap(cluster);
    StorageContainerManager leader = cluster.getScmLeader();
    ContainerInfo containerInfo = leader.getContainerManager()
        .getContainer(ContainerID.valueOf(containerID));
    SCMDRReplicationAssignment initialAssignment =
        leader.getScmDRReplicationManager()
            .allocateOpenContainerAssignment(containerInfo, sourcePipeline);
    assertThat(initialAssignment).isNotNull();

    SCMDRReplicationAssignment fallback = waitForAssignmentState(containerID,
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    shutdownDatanodes(cluster,
        Collections.singletonList(fallback.getTargetDn()));
    waitForDatanodeToBeUnhealthy(fallback.getTargetDn());
    waitPastUnresponsiveTimeout(cluster);
    SCMDRReplicationAssignment replacement = waitForReplacement(fallback);
    assertThat(replacement.getState()).isEqualTo(
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
    assertThat(replacement.getReassignmentCount())
        .isEqualTo(fallback.getReassignmentCount() + 1);

    waitForHostDatanodePromotion(cluster, replacement.getTargetDn(),
        containerID, sourceBcsId);
    waitForDRStateCleanup(cluster, sourceDns, containerID);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent(keyName, data);
  }

  private SCMDRReplicationAssignment waitForAssignmentState(long containerID,
      SCMDRReplicationAssignment.State expectedState)
      throws TimeoutException, InterruptedException {
    AtomicReference<SCMDRReplicationAssignment> observed =
        new AtomicReference<>();
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      if (leader == null) {
        return false;
      }
      SCMDRReplicationAssignment assignment = leader
          .getScmDRReplicationManager().getAssignment(containerID);
      observed.set(assignment);
      return assignment != null && assignment.getState() == expectedState;
    }, 5, 60_000);
    return observed.get();
  }

  private SCMDRReplicationAssignment waitForReplacement(
      SCMDRReplicationAssignment previous)
      throws TimeoutException, InterruptedException {
    AtomicReference<SCMDRReplicationAssignment> observed =
        new AtomicReference<>();
    GenericTestUtils.waitFor(() -> {
      triggerHeartbeats(cluster);
      StorageContainerManager leader = cluster.getScmLeader();
      if (leader == null) {
        return false;
      }
      SCMDRReplicationAssignment assignment = leader
          .getScmDRReplicationManager()
          .getAssignment(previous.getContainerID());
      observed.set(assignment);
      return assignment != null &&
          assignment.getAssignmentEpoch() >
              previous.getAssignmentEpoch() &&
          !assignment.getTargetDn().getID()
              .equals(previous.getTargetDn().getID());
    }, 100, 60_000);
    return observed.get();
  }

  private void waitForDatanodeToBeUnhealthy(DatanodeDetails datanode)
      throws TimeoutException, InterruptedException {
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      if (leader == null) {
        return false;
      }
      try {
        return !leader.getScmNodeManager().getNodeStatus(datanode).isHealthy();
      } catch (Exception e) {
        return true;
      }
    }, 100, 60_000);
  }

}
