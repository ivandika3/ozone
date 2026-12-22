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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.cli.ScmSubcommand;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import picocli.CommandLine;

/**
 * Handler of list data center command.
 */
@CommandLine.Command(
    name = "list",
    description = "List all Data Center with its datanodes",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class ListDcSubcommand extends ScmSubcommand {

  @CommandLine.Option(names = {"-n", "--name"},
      description = "List all datanodes belong to this DC",
      defaultValue = "")
  private String dcName;

  private List<Pipeline> pipelines;

  @Override
  public void execute(ScmClient scmClient) throws IOException {
    pipelines = scmClient.listPipelines();
    List<HddsProtos.Node> nodes = scmClient.queryNode(null,
        null, HddsProtos.QueryScope.CLUSTER, "");

    if (nodes.isEmpty()) {
      System.out.println("No available datanodes");
      return;
    }

    DatanodeDetails sample = DatanodeDetails.getFromProtoBuf(nodes.get(0).getNodeID());
    if (sample.getNetworkLocation().split("/").length != 3) {
      System.out.println("Cluster Schema not include DataCenter.");
      return;
    }

    Map<String, List<DatanodeDetails>> dnMap = nodes.stream()
        .map(p -> DatanodeDetails.getFromProtoBuf(p.getNodeID()))
        .collect(Collectors.groupingBy(this::getDcName));
    Map<String, List<Pipeline>> pipelineMap = pipelines.stream()
        .filter(this::filterPipeline)
        .collect(Collectors.groupingBy(pipeline -> getDcName(pipeline.getNodes().get(0))));

    if (!Strings.isNullOrEmpty(dcName) && !dnMap.containsKey(dcName)) {
      System.out.println("Provided DC name: " + dcName + " not exists in the cluster." +
          " Available DC names are :" + dnMap.keySet());
      return;
    }

    System.out.println("======= Data Center Details =======");
    if (Strings.isNullOrEmpty(dcName)) {
      Set<String> allDcNames = new HashSet<>(dnMap.keySet());
      allDcNames.addAll(pipelineMap.keySet());

      for (String dc : allDcNames) {
        printDcDetails(dc, dnMap.get(dc), pipelineMap.get(dc));
      }
    } else {
      printDcDetails(dcName, dnMap.get(dcName), pipelineMap.get(dcName));
    }
  }

  private static void printDcDetails(String dcName, List<DatanodeDetails> datanodes, List<Pipeline> pipelines) {
    System.out.println("Data Center: " + dcName);
    System.out.println("-----Datanode-----");
    if (datanodes != null) {
      datanodes.forEach(System.out::println);
    }
    System.out.println("-----Pipeline-----");
    if (pipelines != null) {
      pipelines.forEach(System.out::println);
    }
    System.out.println("==================================\n");
  }

  String getDcName(DatanodeDetails dn) {
    String[] parts = dn.getNetworkLocation().split("/");
    // Return the second part of the split array, check length to avoid IndexOutOfBoundsException
    return parts.length > 1 ? parts[1] : "Unknown";
  }

  boolean filterPipeline(Pipeline pipeline) {
    ReplicationConfig rc = pipeline.getReplicationConfig();
    return rc.getReplicationType() == HddsProtos.ReplicationType.RATIS &&
        ((RatisReplicationConfig) rc).getReplicationFactor() == HddsProtos.ReplicationFactor.THREE;
  }
}
