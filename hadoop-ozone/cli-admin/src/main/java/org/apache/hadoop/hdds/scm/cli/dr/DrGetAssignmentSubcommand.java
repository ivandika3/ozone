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

package org.apache.hadoop.hdds.scm.cli.dr;

import java.io.IOException;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DatanodeDetailsProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRAssignmentProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRProgressCheckpointProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetDRAssignmentResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import picocli.CommandLine;

/**
 * Handler to query the current persisted DR assignment for one container.
 */
@CommandLine.Command(
    name = "get-assignment",
    description = "Show the current DR assignment for one container",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class DrGetAssignmentSubcommand extends ScmSubcommand {

  @CommandLine.Parameters(
      arity = "1",
      description = "Container ID for the DR assignment.",
      paramLabel = "<container ID>")
  private Long containerID;

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    GetDRAssignmentResponseProto response =
        scmClient.getDRAssignment(containerID);
    System.out.println("DR assignment found: " + response.getFound());
    if (!response.getFound()) {
      return;
    }
    printAssignment(response.getAssignment());
    if (response.hasProgressCheckpoint()) {
      printProgressCheckpoint(response.getProgressCheckpoint());
    }
  }

  static void printAssignment(DRAssignmentProto assignment) {
    System.out.println("  containerID=" + assignment.getContainerID() +
        " assignmentEpoch=" + assignment.getAssignmentEpoch() +
        " lifecycle=" + assignment.getLifecycleState() +
        " target=" + formatDatanode(assignment.getTargetDn()) +
        " sourceDataCenter=" + assignment.getSourceDataCenter() +
        " targetDataCenter=" + assignment.getTargetDataCenter() +
        " sourceBCSID=" + assignment.getSourceBlockCommitSequenceId() +
        " stateEnterTime=" + assignment.getStateEnterTime() +
        " reassignmentCount=" + assignment.getReassignmentCount());
    System.out.println("  sources=" + assignment.getSourceDnsList().stream()
        .map(DrGetAssignmentSubcommand::formatDatanode)
        .collect(Collectors.joining(",")));
  }

  static void printProgressCheckpoint(
      DRProgressCheckpointProto checkpoint) {
    System.out.println("  checkpoint durableBCSID=" +
        checkpoint.getDurableBlockCommitSequenceId() +
        " sourceBCSID=" + checkpoint.getSourceBlockCommitSequenceId() +
        " status=" + checkpoint.getStatus() +
        " failureCode=" + checkpoint.getFailureCode() +
        " lastReportTime=" + checkpoint.getLastReportReceivedTime() +
        " checkpointTime=" + checkpoint.getCheckpointTime());
  }

  static String formatDatanode(DatanodeDetailsProto datanode) {
    DatanodeDetails details = DatanodeDetails.getFromProtoBuf(datanode);
    String hostName = details.getHostName();
    return hostName == null || hostName.isEmpty() ?
        details.getUuidString() : hostName;
  }
}
