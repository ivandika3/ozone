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
import java.util.Map;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetHostMapResponseProto;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import picocli.CommandLine;

/**
 * Remove operation for hostMap.
 */
@CommandLine.Command(
    name = "remove",
    description = "remove record to hostMap",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class RemoveHostSubcommand extends ScmSubcommand {

  @CommandLine.Option(names = {"-s", "--source"},
      description = "Source DC in the host relation",
      defaultValue = "")
  private String sourceDc;

  @CommandLine.Option(names = {"-t", "--target"},
      description = "Target DC in the host relation",
      defaultValue = "")
  private String targetDc;

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    if (Strings.isNullOrEmpty(sourceDc) || Strings.isNullOrEmpty(targetDc)) {
      System.out.println("Source DC or Target DC should not be empty.");
      return;
    }

    DataCenterGetHostMapResponseProto getHostMapResponseProto = scmClient.handleDataCenterCommand(
        DataCenterCommandUtils.genGetHostMapCommand()).getGetHostMapResponse();

    Map<String, List<String>> hostMap = DataCenterCommandUtils.getHostMap(getHostMapResponseProto);

    List<String> targets = hostMap.get(sourceDc);
    if (targets != null) {
      List<String> mutableTargets = new ArrayList<>(targets);

      if (mutableTargets.remove(targetDc)) {
        System.out.println("Removing " + targetDc + " from " + sourceDc + ".");
        if (mutableTargets.isEmpty()) {
          hostMap.remove(sourceDc);
          System.out.println("Removing sourceDC: " + sourceDc + " as it has no more targets.");
        } else {
          hostMap.put(sourceDc, mutableTargets);
        }
      } else {
        System.out.println(targetDc + " not found for " + sourceDc + ".");
        return;
      }
    } else {
      System.out.println(sourceDc + " not found in the host map");
      return;
    }
    scmClient.handleDataCenterCommand(DataCenterCommandUtils.genSetHostMapCommand(hostMap));
  }
}
