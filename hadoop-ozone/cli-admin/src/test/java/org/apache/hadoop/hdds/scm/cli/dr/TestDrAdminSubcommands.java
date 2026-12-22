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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRAssignmentProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetDRAssignmentResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.ListDRAssignmentsResponseProto;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

/**
 * Tests DR admin CLI actions.
 */
class TestDrAdminSubcommands {
  private final ByteArrayOutputStream outContent = new ByteArrayOutputStream();
  private final PrintStream originalOut = System.out;

  @BeforeEach
  void setup() throws Exception {
    System.setOut(new PrintStream(outContent, false,
        StandardCharsets.UTF_8.name()));
  }

  @AfterEach
  void tearDown() {
    System.setOut(originalOut);
  }

  @Test
  void drCommandsRegisterSubcommands() {
    assertThat(new CommandLine(new DrCommands()).getSubcommands())
        .containsOnlyKeys("enable", "disable", "report", "get-assignment", "list-assignments");
  }

  @Test
  void getAssignmentRendersEpoch() throws Exception {
    ScmClient scmClient = mock(ScmClient.class);
    when(scmClient.getDRAssignment(43L)).thenReturn(
        GetDRAssignmentResponseProto.newBuilder()
            .setFound(true)
            .setAssignment(DRAssignmentProto.newBuilder()
                .setContainerID(43L)
                .setAssignmentEpoch(8L)
                .addSourceDns(MockDatanodeDetails.randomDatanodeDetails()
                    .getProtoBufMessage())
                .setTargetDn(MockDatanodeDetails.randomDatanodeDetails()
                    .getProtoBufMessage())
                .setSourceDataCenter("dc1")
                .setTargetDataCenter("dc2")
                .setSourceBlockCommitSequenceId(100L)
                .setLifecycleState("OPEN")
                .setReassignmentCount(3)
                .build())
            .build());
    DrGetAssignmentSubcommand command = new DrGetAssignmentSubcommand();
    new CommandLine(command).parseArgs("43");

    command.execute(scmClient);

    verify(scmClient).getDRAssignment(43L);
    String output = outContent.toString(StandardCharsets.UTF_8.name());
    assertThat(output).contains("DR assignment found: true");
    assertThat(output).contains("containerID=43");
    assertThat(output).contains("assignmentEpoch=8");
    assertThat(output).contains("lifecycle=OPEN");
    assertThat(output).contains("reassignmentCount=3");
  }

  @Test
  void getAssignmentRejectsContainerIdOption() {
    DrGetAssignmentSubcommand command = new DrGetAssignmentSubcommand();
    CommandLine commandLine = new CommandLine(command);

    assertThrows(CommandLine.ParameterException.class,
        () -> commandLine.parseArgs("--container-id", "43"));
  }

  @Test
  void getAssignmentRequiresPositionalContainerId() {
    DrGetAssignmentSubcommand command = new DrGetAssignmentSubcommand();

    assertThrows(CommandLine.MissingParameterException.class,
        () -> new CommandLine(command).parseArgs());
  }

  @Test
  void listAssignmentsUsesContainerPagination() throws Exception {
    ScmClient scmClient = mock(ScmClient.class);
    when(scmClient.listDRAssignments(40L, 2)).thenReturn(
        ListDRAssignmentsResponseProto.newBuilder()
            .addAssignments(GetDRAssignmentResponseProto.newBuilder()
                .setFound(true)
                .setAssignment(DRAssignmentProto.newBuilder()
                    .setContainerID(43L)
                    .setAssignmentEpoch(8L)
                    .setTargetDn(MockDatanodeDetails.randomDatanodeDetails()
                        .getProtoBufMessage())
                    .setLifecycleState("OPEN")
                    .build())
                .build())
            .build());
    DrListAssignmentsSubcommand command = new DrListAssignmentsSubcommand();
    new CommandLine(command).parseArgs("--start", "40", "--count", "2");

    command.execute(scmClient);

    verify(scmClient).listDRAssignments(40L, 2);
    assertThat(outContent.toString(StandardCharsets.UTF_8.name()))
        .contains("containerID=43", "assignmentEpoch=8", "lifecycle=OPEN");
  }

  @Test
  void listAssignmentsRejectsInvalidPagination() {
    ScmClient scmClient = mock(ScmClient.class);
    DrListAssignmentsSubcommand negativeStart =
        new DrListAssignmentsSubcommand();
    new CommandLine(negativeStart).parseArgs("--start", "-1");
    assertThrows(CommandLine.ParameterException.class,
        () -> negativeStart.execute(scmClient));
    DrListAssignmentsSubcommand zeroCount = new DrListAssignmentsSubcommand();
    new CommandLine(zeroCount).parseArgs("--count", "0");
    assertThrows(CommandLine.ParameterException.class,
        () -> zeroCount.execute(scmClient));
    DrListAssignmentsSubcommand largeCount = new DrListAssignmentsSubcommand();
    new CommandLine(largeCount).parseArgs("--count", "1001");
    assertThrows(CommandLine.ParameterException.class,
        () -> largeCount.execute(scmClient));
  }

}
