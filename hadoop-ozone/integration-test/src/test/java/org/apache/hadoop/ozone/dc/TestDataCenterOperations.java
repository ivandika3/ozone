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

package org.apache.hadoop.ozone.dc;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NETWORK_TOPOLOGY_SCHEMA_FILE;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genGetHostMapCommand;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genGetShadowCommand;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genSetHostMapCommand;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genSetShadowCommand;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandResponseProto;
import org.apache.hadoop.hdds.scm.cli.ContainerOperationClient;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineManager;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.UniformDatanodesFactory;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests DataCenterManager operations through the SCM client.
 */
@Timeout(300)
public class TestDataCenterOperations {

  private static ScmClient scmClient;
  private static MiniOzoneCluster cluster;

  @BeforeAll
  public static void setup() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_SCM_NETWORK_TOPOLOGY_SCHEMA_FILE, "network-topology-dc.xml");
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, false);
    cluster = MiniOzoneCluster.newBuilder(conf)
        .setNumDatanodes(6)
        // setRacks gives the datanodes synthetic hostnames which only SCM uses for topology resolution.
        // Datanodes must connect by IP address, as the synthetic hostnames do not resolve locally.
        .setDatanodeFactory(datanodeFactoryWithoutHostname())
        .setRacks(new String[] {"/dc1/rack1", "/dc1/rack2", "/dc1/rack3", "/dc2/rack1", "/dc2/rack2", "/dc2/rack3"})
        .build();
    cluster.waitForClusterToBeReady();
    scmClient = new ContainerOperationClient(conf);
  }

  private static MiniOzoneCluster.DatanodeFactory datanodeFactoryWithoutHostname() {
    UniformDatanodesFactory factory = UniformDatanodesFactory.newBuilder().build();
    return conf -> {
      OzoneConfiguration dnConf = factory.apply(conf);
      dnConf.setBoolean(HddsConfigKeys.HDDS_DATANODE_USE_DN_HOSTNAME, false);
      return dnConf;
    };
  }

  @AfterAll
  public static void cleanup() throws Exception {
    if (scmClient != null) {
      scmClient.close();
    }
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  @Test
  public void testDataCenterManagerOperations() throws Exception {
    scmClient.handleDataCenterCommand(genSetShadowCommand(Collections.emptyList()));
    Map<String, List<String>> hostMap = DataCenterCommandUtils.getHostMap(
        scmClient.handleDataCenterCommand(genGetHostMapCommand()).getGetHostMapResponse());
    assertEquals(0, hostMap.size());

    Map<String, List<String>> newHostMap = new HashMap<>();
    newHostMap.put("dc1", Arrays.asList("dc2", "dc3"));
    newHostMap.put("dc2", Arrays.asList("dc1", "dc3"));
    newHostMap.put("dc3", Arrays.asList("dc1", "dc2"));
    scmClient.handleDataCenterCommand(genSetHostMapCommand(newHostMap));
    assertEquals(newHostMap, DataCenterCommandUtils.getHostMap(
        scmClient.handleDataCenterCommand(genGetHostMapCommand()).getGetHostMapResponse()));

    List<String> shadow = DataCenterCommandUtils.getShadow(
        scmClient.handleDataCenterCommand(genGetShadowCommand()).getGetShadowResponse());
    assertEquals(0, shadow.size());

    List<String> newShadow = Collections.singletonList("dc2");
    scmClient.handleDataCenterCommand(genSetShadowCommand(newShadow));
    assertEquals(newShadow, DataCenterCommandUtils.getShadow(
        scmClient.handleDataCenterCommand(genGetShadowCommand()).getGetShadowResponse()));
  }

  @Test
  public void testShadowClosesPipelinesInDataCenter() throws Exception {
    scmClient.handleDataCenterCommand(genSetShadowCommand(Collections.emptyList()));
    PipelineManager pipelineManager = cluster.getStorageContainerManager().getPipelineManager();
    GenericTestUtils.waitFor(() -> pipelineManager.getPipelines().stream().anyMatch(p -> !p.isClosed()), 500, 60000);
    Pipeline pipeline = pipelineManager.getPipelines().stream()
        .filter(candidate -> !candidate.isClosed())
        .findFirst()
        .orElseThrow(AssertionError::new);
    String dataCenter = pipeline.getNodes().get(0).getNetworkLocation().split("/")[1];

    DataCenterCommandResponseProto response =
        scmClient.handleDataCenterCommand(genSetShadowCommand(Collections.singletonList(dataCenter)));

    assertThat(response.getSetShadowResponse().getClosedPipelineCount()).isPositive();
    assertTrue(pipelineManager.getPipeline(pipeline.getId()).isClosed());
  }
}
