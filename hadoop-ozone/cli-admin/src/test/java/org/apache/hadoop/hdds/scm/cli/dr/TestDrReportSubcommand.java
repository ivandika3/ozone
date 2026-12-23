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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRReportEntryProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRStaleReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetDRReportResponseProto;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

/**
 * Tests DR report CLI rendering.
 */
class TestDrReportSubcommand {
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
  void rendersTriageFieldsForLaggingContainers() throws Exception {
    ScmClient scmClient = mock(ScmClient.class);
    when(scmClient.getDRReport(anyInt(), anyInt(), anyInt(), anyString(),
        anyList())).thenReturn(
        GetDRReportResponseProto.newBuilder()
            .setReport(DRReportProto.newBuilder()
                .setEnabled(true)
                .setMaxRpoLagMillis(120_000L)
                .setWarningCount(0)
                .setCriticalCount(1)
                .setProtectedOpenContainerCount(1)
                .setPromotionPendingCount(0)
                .setDeletionPendingCount(0)
                .setOpenCount(1)
                .setFallbackCopyPendingCount(1)
                .setStaleDrReplicaCount(1)
                .addStaleDrReplicas(DRStaleReplicaProto.newBuilder()
                    .setContainerID(9L)
                    .setDatanodeUuid("dn-uuid")
                    .setDatanode("dn-host")
                    .setState("CLOSED")
                    .setSourceBlockCommitSequenceId(12L)
                    .setDurableBlockCommitSequenceId(11L)
                    .setDiagnostic("STALE_NO_ASSIGNMENT")
                    .setAssignmentEpoch(-1L)
                    .setObservedTime(3_000L))
                .addTopLaggingContainers(DRReportEntryProto.newBuilder()
                    .setContainerID(1L)
                    .setRpoLagMillis(120_000L)
                    .setDurableBlockCommitSequenceId(10L)
                    .setSourceBlockCommitSequenceId(12L)
                    .setRpoState("CRITICAL")
                    .setOldestUnrecoveredPutBlockTime(1_000L)
                    .setLastProgressReportTime(2_000L)
                    .setTarget("target-dn")
                    .setActiveSource("source-dn")
                    .setFailureCode("NONE")
                    .setLifecycleState("OPEN")
                    .setMessage("lagging"))
                .addCriticalContainerSample(DRReportEntryProto.newBuilder()
                    .setContainerID(1L)
                    .setRpoLagMillis(120_000L)
                    .setDurableBlockCommitSequenceId(10L)
                    .setSourceBlockCommitSequenceId(12L)
                    .setRpoState("CRITICAL"))
                .addWarningContainerSample(DRReportEntryProto.newBuilder()
                    .setContainerID(2L)
                    .setRpoLagMillis(90_000L)
                    .setDurableBlockCommitSequenceId(20L)
                    .setSourceBlockCommitSequenceId(30L)
                    .setRpoState("WARNING"))
                .build())
            .build());

    DrReportSubcommand command = new DrReportSubcommand();
    new CommandLine(command).parseArgs("--top", "1", "--stale-limit", "2",
        "--sample-limit", "3", "--filter", "states", "--state",
        "OPEN,PROMOTING");
    command.execute(scmClient);

    String output = outContent.toString(StandardCharsets.UTF_8.name());
    verify(scmClient).getDRReport(1, 2, 3, "states",
        Arrays.asList("OPEN", "PROMOTING"));
    assertThat(output).contains("Open assignments: 1");
    assertThat(output).contains("Fallback copy pending assignments: 1");
    assertThat(output).contains("Warning container sample:");
    assertThat(output).contains("Critical container sample:");
    assertThat(output).contains("oldestUnrecoveredPutBlockTime=1000");
    assertThat(output).contains("lastReportTime=2000");
    assertThat(output).contains("target=target-dn");
    assertThat(output).contains("activeSource=source-dn");
    assertThat(output).contains("failureCode=NONE");
    assertThat(output).contains("lifecycle=OPEN");
    assertThat(output).contains("Stale DR replicas: 1");
    assertThat(output).contains("container=9");
    assertThat(output).contains("diagnostic=STALE_NO_ASSIGNMENT");
    assertThat(output).contains("durableBCSID=11");
  }

  @Test
  void requestsReportForIndividualContainer() throws Exception {
    ScmClient scmClient = mock(ScmClient.class);
    when(scmClient.getDRReport(43L)).thenReturn(
        GetDRReportResponseProto.newBuilder()
            .setContainerID(43L)
            .setReport(DRReportProto.newBuilder()
                .setEnabled(true)
                .setMaxRpoLagMillis(0L)
                .setWarningCount(0)
                .setCriticalCount(0)
                .setProtectedOpenContainerCount(0)
                .setPromotionPendingCount(0)
                .setDeletionPendingCount(0)
                .build())
            .build());
    DrReportSubcommand command = new DrReportSubcommand();
    new CommandLine(command).parseArgs("43");

    command.execute(scmClient);

    verify(scmClient).getDRReport(43L);
    String output = outContent.toString(StandardCharsets.UTF_8.name());
    assertThat(output).contains("No DR progress found for container 43");
    assertThat(output).doesNotContain("Warning containers:");
  }

  @Test
  void rejectsInvalidReportLimits() {
    ScmClient scmClient = mock(ScmClient.class);
    DrReportSubcommand negativeTop = new DrReportSubcommand();
    new CommandLine(negativeTop).parseArgs("--top", "-1");
    assertThrows(CommandLine.ParameterException.class,
        () -> negativeTop.execute(scmClient));
    DrReportSubcommand largeStaleLimit = new DrReportSubcommand();
    new CommandLine(largeStaleLimit).parseArgs("--stale-limit", "1001");
    assertThrows(CommandLine.ParameterException.class,
        () -> largeStaleLimit.execute(scmClient));
    DrReportSubcommand negativeSampleLimit = new DrReportSubcommand();
    new CommandLine(negativeSampleLimit).parseArgs("--sample-limit", "-1");
    assertThrows(CommandLine.ParameterException.class,
        () -> negativeSampleLimit.execute(scmClient));
  }

  @Test
  void scmClientExposesSeparateDRReportMethods() {
    assertThat(Arrays.stream(ScmClient.class.getMethods())
        .filter(method -> method.getName().equals("getDRReport"))
        .map(method -> method.getParameterCount()))
        .containsExactlyInAnyOrder(1, 5);
  }

}
