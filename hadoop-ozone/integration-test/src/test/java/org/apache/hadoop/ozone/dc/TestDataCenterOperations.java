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

import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genGetHostMapCommand;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genGetShadowCommand;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genSetHostMapCommand;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genSetShadowCommand;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.scm.cli.ContainerOperationClient;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import org.apache.hadoop.ozone.MiniOzoneCluster;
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
    cluster = MiniOzoneCluster.newBuilder(conf).setNumDatanodes(1).build();
    cluster.waitForClusterToBeReady();
    scmClient = new ContainerOperationClient(conf);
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
}
