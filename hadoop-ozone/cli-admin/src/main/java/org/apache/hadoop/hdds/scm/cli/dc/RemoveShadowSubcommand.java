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

import com.google.common.base.Strings;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetShadowResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import picocli.CommandLine;

/**
 * Remove operation for shadow.
 */
@CommandLine.Command(
    name = "remove",
    description = "remove DC from Shadow",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class RemoveShadowSubcommand extends ScmSubcommand {

  @CommandLine.Option(names = {"-n", "--name"},
      description = "DC to be removed from shadow",
      defaultValue = "")
  private String dcName;

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    if (Strings.isNullOrEmpty(dcName)) {
      System.out.println("DC should not be empty.");
      return;
    }

    DataCenterGetShadowResponseProto getShadowResponseProto = scmClient.handleDataCenterCommand(
        DataCenterCommandUtils.genGetShadowCommand()).getGetShadowResponse();

    List<String> originalList = DataCenterCommandUtils.getShadow(getShadowResponseProto);
    List<String> list = new ArrayList<>(originalList);

    if (list.remove(dcName)) {
      System.out.println("Removing " + dcName + " from shadow");
    } else {
      System.out.println(dcName + " not found in shadow");
      return;
    }
    scmClient.handleDataCenterCommand(DataCenterCommandUtils.genSetShadowCommand(list));
  }
}
