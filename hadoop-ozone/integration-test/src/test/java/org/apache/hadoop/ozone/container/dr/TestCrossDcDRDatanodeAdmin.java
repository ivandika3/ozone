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
import java.util.HashMap;
import java.util.List;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.ozone.client.io.KeyOutputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.ozone.test.GenericTestUtils;
import org.apache.ozone.test.tag.Slow;
import org.junit.jupiter.api.Test;

@Slow("HDDS-18228")
class TestCrossDcDRDatanodeAdmin
    extends CrossDcDRReplicationPipelineTestBase {

  @Test
  void sourceDatanodeMaintenanceReplicatesClosedKey() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE);
    byte[] record = "written-during-source-maintenance".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    DatanodeDetails maintenanceDn;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-source-maintenance",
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
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      maintenanceDn = cluster.getScmLeader().getScmNodeManager()
          .getNode(DatanodeID.fromUuidString(sourceDns.get(0).getUuidString()));
      cluster.getScmLeader().getScmDecommissionManager()
          .startMaintenance(maintenanceDn, 1);
      waitForDatanodeOperationalState(cluster, maintenanceDn,
          HddsProtos.NodeOperationalState.ENTERING_MAINTENANCE);
      writer.awaitWriteAfter(writer.getWrittenByteCount());
      writer.close();
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    }

    waitForSourceReplicasClosed(cluster, sourceDns, containerID);
    waitForDatanodeOperationalState(cluster, maintenanceDn,
        HddsProtos.NodeOperationalState.IN_MAINTENANCE);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-source-maintenance",
        concatenate(initial, writer.getWrittenData()));
  }

  @Test
  void sourceDatanodeDecommissionReplicatesClosedKey() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE);
    byte[] record = "written-during-source-decommission".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    DatanodeDetails decommissionedDn;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-source-decommission",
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
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);
      waitForFullBlockDelta(cluster, sourceDns, containerID);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      decommissionedDn = cluster.getScmLeader().getScmNodeManager()
          .getNode(DatanodeID.fromUuidString(sourceDns.get(0).getUuidString()));
      cluster.getScmLeader().getScmDecommissionManager()
          .startDecommission(decommissionedDn);
      waitForDatanodeOperationalState(cluster, decommissionedDn,
          HddsProtos.NodeOperationalState.DECOMMISSIONING);
      writer.awaitWriteAfter(writer.getWrittenByteCount());
      writer.close();
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    }

    waitForSourceReplicasClosed(cluster, sourceDns, containerID);
    waitForDatanodeOperationalState(cluster, decommissionedDn,
        HddsProtos.NodeOperationalState.DECOMMISSIONED);
    waitForHostReplicaPromotion(cluster, sourceDns, containerID, sourceBcsId);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-source-decommission",
        concatenate(initial, writer.getWrittenData()));
  }

  @Test
  void hostDatanodeMaintenanceReplicatesClosedKey() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE / 2);
    byte[] record = "written-during-host-maintenance".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    DatanodeDetails maintenanceDn;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-host-maintenance",
        BLOCK_SIZE, ReplicationType.RATIS, ReplicationFactor.THREE,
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
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      SCMDRReplicationAssignment assignment = cluster.getScmLeader()
          .getScmDRReplicationManager().getAssignment(containerID);
      assertThat(assignment).isNotNull();
      maintenanceDn = cluster.getScmLeader().getScmNodeManager()
          .getNode(DatanodeID.fromUuidString(
              assignment.getTargetDn().getUuidString()));
      assertThat(maintenanceDn).isNotNull();
      cluster.getScmLeader().getScmDecommissionManager()
          .startMaintenance(maintenanceDn, 1);
      waitForDatanodeOperationalState(cluster, maintenanceDn,
          HddsProtos.NodeOperationalState.ENTERING_MAINTENANCE);
      writer.awaitWriteAfter(writer.getWrittenByteCount());
      writer.close();
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    }

    waitForFullBlockDelta(cluster, sourceDns, containerID);
    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForHostDatanodePromotion(cluster, maintenanceDn, containerID,
        sourceBcsId);
    waitForDatanodeOperationalState(cluster, maintenanceDn,
        HddsProtos.NodeOperationalState.IN_MAINTENANCE);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-host-maintenance",
        concatenate(initial, writer.getWrittenData()));
  }

  @Test
  void hostDatanodeDecommissionReplicatesClosedKey() throws Exception {
    byte[] initial = fixedLengthData(BLOCK_SIZE / 2);
    byte[] record = "written-during-host-decommission".getBytes(
        StandardCharsets.UTF_8);
    long containerID;
    long sourceBcsId;
    List<DatanodeDetails> sourceDns;
    DatanodeDetails decommissionedDn;
    ContinuousKeyWriter writer;
    try (OzoneOutputStream key = bucket.createKey("dr-host-decommission",
        BLOCK_SIZE, ReplicationType.RATIS, ReplicationFactor.THREE,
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
      GenericTestUtils.waitFor(() ->
          hasDRAssignmentAndProgressCheckpoint(cluster, containerID),
          500, 60_000);

      writer = new ContinuousKeyWriter(key, record);
      writer.start();
      writer.awaitFirstWrite();
      SCMDRReplicationAssignment assignment = cluster.getScmLeader()
          .getScmDRReplicationManager().getAssignment(containerID);
      assertThat(assignment).isNotNull();
      decommissionedDn = cluster.getScmLeader()
          .getScmNodeManager().getNode(DatanodeID.fromUuidString(
              assignment.getTargetDn().getUuidString()));
      assertThat(decommissionedDn).isNotNull();
      cluster.getScmLeader().getScmDecommissionManager()
          .startDecommission(decommissionedDn);
      waitForDatanodeOperationalState(cluster, decommissionedDn,
          HddsProtos.NodeOperationalState.DECOMMISSIONING);
      writer.awaitWriteAfter(writer.getWrittenByteCount());
      writer.close();
      key.close();
      sourceBcsId = minSourceBcsId(cluster, sourceDns, containerID);
    }

    waitForFullBlockDelta(cluster, sourceDns, containerID);
    cluster.getStorageContainerLocationClient().closeContainer(containerID);
    waitForHostDatanodePromotion(cluster, decommissionedDn, containerID,
        sourceBcsId);
    waitForDatanodeOperationalState(cluster, decommissionedDn,
        HddsProtos.NodeOperationalState.DECOMMISSIONED);
    shutdownDatanodes(cluster, sourceDns);
    assertKeyContent("dr-host-decommission",
        concatenate(initial, writer.getWrittenData()));
  }

}
