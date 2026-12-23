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
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.GetDRAssignmentResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import picocli.CommandLine;

/**
 * Handler to list persisted DR assignments.
 */
@CommandLine.Command(
    name = "list-assignments",
    description = "List persisted DR assignments",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class DrListAssignmentsSubcommand extends ScmSubcommand {
  private static final int MAX_DR_ASSIGNMENT_PAGE_SIZE = 1000;

  @CommandLine.Spec
  private CommandLine.Model.CommandSpec spec;

  @CommandLine.Option(names = {"-s", "--start"},
      description = "Container ID after which to start the iteration")
  private long startContainerID;

  @CommandLine.Option(names = {"-c", "--count"},
      defaultValue = "20",
      description = "Maximum number of assignments to list (1-1000)")
  private int count;

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    validatePagination();
    for (GetDRAssignmentResponseProto assignment : scmClient.listDRAssignments(
        startContainerID, count).getAssignmentsList()) {
      DrGetAssignmentSubcommand.printAssignment(assignment.getAssignment());
      if (assignment.hasProgressCheckpoint()) {
        DrGetAssignmentSubcommand.printProgressCheckpoint(
            assignment.getProgressCheckpoint());
      }
    }
  }

  private void validatePagination() {
    if (startContainerID < 0) {
      throw new CommandLine.ParameterException(spec.commandLine(),
          "--start cannot be negative.");
    }
    if (count < 1 || count > MAX_DR_ASSIGNMENT_PAGE_SIZE) {
      throw new CommandLine.ParameterException(spec.commandLine(),
          "--count must be between 1 and " + MAX_DR_ASSIGNMENT_PAGE_SIZE + ".");
    }
  }
}
