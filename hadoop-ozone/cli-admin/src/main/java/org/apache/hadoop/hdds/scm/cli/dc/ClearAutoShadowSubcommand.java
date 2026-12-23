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

package org.apache.hadoop.hdds.scm.cli.dc;

import java.io.IOException;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import picocli.CommandLine;
import picocli.CommandLine.Model.CommandSpec;

/**
 * Clears automatic shadow ownership for a data center.
 */
@CommandLine.Command(
    name = "clear-auto",
    description = "Clear automatic shadow ownership for a data center",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class ClearAutoShadowSubcommand extends ScmSubcommand {

  @CommandLine.Option(names = {"-n", "--name"},
      description = "Data center to clear from automatic shadow",
      required = true)
  private String dataCenter;

  @CommandLine.Spec
  private CommandSpec spec;

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    String normalizedDataCenter = dataCenter.trim();
    if (normalizedDataCenter.isEmpty()) {
      throw new CommandLine.ParameterException(spec.commandLine(),
          "Data center should not be blank.");
    }
    boolean cleared = scmClient.handleDataCenterCommand(
        DataCenterCommandUtils.genClearAutoShadowCommand(normalizedDataCenter))
        .getClearAutoShadowResponse().getCleared();
    if (cleared) {
      System.out.println("Cleared automatic shadow for " +
          normalizedDataCenter + ".");
    } else {
      System.out.println(normalizedDataCenter +
          " is not automatically shadowed.");
    }
  }
}
