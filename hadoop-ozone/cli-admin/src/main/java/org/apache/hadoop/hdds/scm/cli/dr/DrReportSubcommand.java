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
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRReportEntryProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRReportProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DRStaleReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetDRReportResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import picocli.CommandLine;

/**
 * Handler to query SCM DR report.
 */
@CommandLine.Command(
    name = "report",
    description = {
        "Show DR replication report.",
        "Open assignments are active OPEN assignments.",
        "Protected open containers are OPEN assignments with a reported " +
            "active target DR replica.",
        "Stale DR replicas are cleanup-actionable reports with no assignment, " +
            "a non-target DN, or an old assignment epoch.",
        "Promoted assignments are retained terminal assignments; their " +
            "historical DR reports are not stale replicas."
    },
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class DrReportSubcommand extends ScmSubcommand {
  private static final int MAX_DR_ADMIN_RESULT_LIMIT = 1000;

  @CommandLine.Spec
  private CommandLine.Model.CommandSpec spec;

  @CommandLine.Parameters(
      arity = "0..1",
      description = "Optional container ID for an individual DR progress report.",
      paramLabel = "<container ID>")
  private Long containerID;

  @CommandLine.Option(
      names = {"--top"},
      defaultValue = "10",
      description = "Maximum number of lagging containers to show.")
  private int topN;

  @CommandLine.Option(
      names = {"--stale-limit"},
      defaultValue = "10",
      description = "Maximum number of stale DR replica diagnostics to show.")
  private int staleReplicaLimit;

  @CommandLine.Option(
      names = {"--sample-limit"},
      defaultValue = "10",
      description = "Maximum number of warning and critical containers to show.")
  private int sampleLimit;

  @CommandLine.Option(
      names = {"--filter"},
      defaultValue = "active",
      description = "Lifecycle filter: active, promoted, states, or all.")
  private String filter;

  @CommandLine.Option(
      names = {"--state"},
      split = ",",
      description = "Lifecycle state names for --filter states.")
  private List<String> lifecycleStates = Collections.emptyList();

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    validateLimits();
    GetDRReportResponseProto response = containerID == null ?
        scmClient.getDRReport(topN, staleReplicaLimit, sampleLimit, filter,
            lifecycleStates) :
        scmClient.getDRReport(containerID);
    DRReportProto report = response.getReport();
    if (containerID != null) {
      printIndividualReport(report);
      return;
    }
    System.out.println("DR enabled: " + report.getEnabled());
    System.out.println("DR pipeline limit: " + report.getDrPipelineLimit() + " (0 means no additional limit)");
    System.out.println("Non-closed DR pipelines: " + report.getDrPipelineCount());
    System.out.println("Max RPO lag millis: " + report.getMaxRpoLagMillis());
    System.out.println("Warning containers: " + report.getWarningCount());
    System.out.println("Critical containers: " + report.getCriticalCount());
    System.out.println("Protected open containers: " +
        report.getProtectedOpenContainerCount());
    System.out.println("Promotion pending: " +
        report.getPromotionPendingCount());
    System.out.println("Deletion pending: " +
        report.getDeletionPendingCount());
    System.out.println("Open assignments: " + report.getOpenCount());
    System.out.println("Closed catching-up assignments: " +
        report.getClosedCatchingUpCount());
    System.out.println("Promoting assignments: " +
        report.getPromotingCount());
    System.out.println("Promoted assignments: " +
        report.getPromotedCount());
    System.out.println("Fallback copy pending assignments: " +
        report.getFallbackCopyPendingCount());
    System.out.println("Stale DR replicas: " +
        report.getStaleDrReplicaCount());
    printContainerSample("Warning container sample:",
        report.getWarningContainerSampleList());
    printContainerSample("Critical container sample:",
        report.getCriticalContainerSampleList());
    System.out.println("Top lagging containers:");
    for (DRReportEntryProto entry : report.getTopLaggingContainersList()) {
      printEntry(entry);
    }
    if (report.getStaleDrReplicasCount() > 0) {
      System.out.println("Stale DR replica diagnostics:");
    }
    for (DRStaleReplicaProto replica : report.getStaleDrReplicasList()) {
      System.out.println("  container=" + replica.getContainerID() +
          " datanode=" + replica.getDatanode() +
          " datanodeUuid=" + replica.getDatanodeUuid() +
          " state=" + replica.getState() +
          " durableBCSID=" + replica.getDurableBlockCommitSequenceId() +
          " sourceBCSID=" + replica.getSourceBlockCommitSequenceId() +
          " diagnostic=" + replica.getDiagnostic() +
          " assignmentEpoch=" + replica.getAssignmentEpoch() +
          " observedTime=" + replica.getObservedTime());
    }
  }

  private void validateLimits() {
    validateLimit("--top", topN, 0);
    validateLimit("--stale-limit", staleReplicaLimit, 0);
    validateLimit("--sample-limit", sampleLimit, 0);
  }

  private void validateLimit(String option, int limit, int minimum) {
    if (limit < minimum || limit > MAX_DR_ADMIN_RESULT_LIMIT) {
      throw new CommandLine.ParameterException(spec.commandLine(), option +
          " must be between " + minimum + " and " +
          MAX_DR_ADMIN_RESULT_LIMIT + ".");
    }
  }

  private void printIndividualReport(DRReportProto report) {
    if (report.getTopLaggingContainersCount() == 0) {
      System.out.println("No DR progress found for container " + containerID);
      return;
    }
    System.out.println("DR progress for container " + containerID + ":");
    printEntry(report.getTopLaggingContainers(0));
  }

  private static void printContainerSample(String heading,
      List<DRReportEntryProto> entries) {
    if (entries.isEmpty()) {
      return;
    }
    System.out.println(heading);
    for (DRReportEntryProto entry : entries) {
      printEntry(entry);
    }
  }

  private static void printEntry(DRReportEntryProto entry) {
    System.out.println("  " + entry.getContainerID() +
        " lag=" + entry.getRpoLagMillis() +
        " durableBCSID=" + entry.getDurableBlockCommitSequenceId() +
        " sourceBCSID=" + entry.getSourceBlockCommitSequenceId() +
        " oldestUnrecoveredPutBlockTime=" +
        entry.getOldestUnrecoveredPutBlockTime() +
        " lastReportTime=" + entry.getLastProgressReportTime() +
        " target=" + entry.getTarget() +
        " activeSource=" + entry.getActiveSource() +
        " failureCode=" + entry.getFailureCode() +
        " lifecycle=" + entry.getLifecycleState() +
        " message=" + entry.getMessage() +
        " state=" + entry.getRpoState());
  }
}
