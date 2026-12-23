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
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetHostMapResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import picocli.CommandLine;

/**
 * Get HostMap command.
 */
@CommandLine.Command(
    name = "get",
    description = "List all Host relationship",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class GetHostSubcommand extends ScmSubcommand {

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    DataCenterGetHostMapResponseProto getHostMapResponseProto = scmClient.handleDataCenterCommand(
        DataCenterCommandUtils.genGetHostMapCommand()).getGetHostMapResponse();

    Map<String, List<String>> hostMap = DataCenterCommandUtils.getHostMap(getHostMapResponseProto);
    StringBuilder output = new StringBuilder("======= Data Center Host Map =======\n");
    for (Map.Entry<String, List<String>> entry : hostMap.entrySet()) {
      output.append("Source Data Center: ").append(entry.getKey()).append("\n");
      output.append("Host Data Centers:\n");
      for (String hostDc : entry.getValue()) {
        output.append("  - ").append(hostDc).append("\n");
      }
      output.append("-----------------------------------\n");
    }
    System.out.println(output.toString());
  }
}
