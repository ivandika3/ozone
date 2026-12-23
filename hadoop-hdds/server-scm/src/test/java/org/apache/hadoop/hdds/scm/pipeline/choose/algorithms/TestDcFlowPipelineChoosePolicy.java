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

package org.apache.hadoop.hdds.scm.pipeline.choose.algorithms;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.Arrays;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.scm.PipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.ScmConfig;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetConstants;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.net.NodeImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Test for {@link DcFlowPipelineChoosePolicy} with source data center d1 and
 * target data center d3.
 */
public class TestDcFlowPipelineChoosePolicy {

  private static OzoneConfiguration createConf() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setClass("hdds.scm.pipeline.choose.policy.impl", DcFlowPipelineChoosePolicy.class,
        PipelineChoosePolicy.class);
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC, "d1");
    conf.set(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC, "d3");
    return conf;
  }

  private static PipelineChoosePolicy createPolicy(OzoneConfiguration conf) throws SCMException {
    return PipelineChoosePolicyFactory.getPolicy(null, conf.getObject(ScmConfig.class), conf, false);
  }

  public static Stream<Object[]> setupDatanodes() {
    return Stream.of(
        new Object[] {new Node[] {
            createDatanode("1.1.1.1", "/d1/r1"),
            createDatanode("2.2.2.2", "/d1/r1"),
            createDatanode("3.3.3.3", "/d1/r2"),
            createDatanode("4.4.4.4", "/d1/r2"),
            createDatanode("5.5.5.5", "/d1/r2"),
            createDatanode("6.6.6.6", "/d2/r3"),
            createDatanode("7.7.7.7", "/d2/r3"),
            createDatanode("8.8.8.8", "/d2/r3"),
        }},
        new Object[] {new Node[] {
            createDatanode("1.1.1.1", "/d1/r1"),
            createDatanode("2.2.2.2", "/d1/r1"),
            createDatanode("3.3.3.3", "/d1/r2"),
            createDatanode("4.4.4.4", "/d1/r2"),
            createDatanode("5.5.5.5", "/d1/r2"),
            createDatanode("6.6.6.6", "/d2/r3"),
            createDatanode("7.7.7.7", "/d2/r3"),
            createDatanode("8.8.8.8", "/d2/r3"),
            createDatanode("9.9.9.9", "/d3/r4"),
            createDatanode("10.10.10.10", "/d3/r4"),
            createDatanode("11.11.11.11", "/d3/r4"),
        }});
  }

  @ParameterizedTest
  @MethodSource("setupDatanodes")
  public void testClientNode(Node[] nodes) throws SCMException {
    NodeSchemaManager.getInstance().init(new NodeSchema[] {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA},
        true);
    NetworkTopology cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    Arrays.stream(nodes).forEach(cluster::add);
    DcFlowPipelineChoosePolicy policy = (DcFlowPipelineChoosePolicy) createPolicy(createConf());

    assertEquals(cluster.getNode("/"), policy.getCheckScope("", cluster));
    assertEquals(cluster.getNode("/"), policy.getCheckScope("/", cluster));
    assertEquals(cluster.getNode("/"), policy.getCheckScope("/switch1", cluster));
    assertEquals(cluster.getNode("/"), policy.getCheckScope("switch1", cluster));

    // clients in the source data center prefer the target data center, if it exists
    Node expectedForSource = cluster.getNode("/d3") != null ? cluster.getNode("/d3") : cluster.getNode("/d1");
    assertEquals(expectedForSource, policy.getCheckScope("/d1/switch1/node", cluster));
    assertEquals(cluster.getNode("/d2"), policy.getCheckScope("/d2/switch1/node", cluster));
    if (cluster.getNode("/d3") != null) {
      assertEquals(cluster.getNode("/d3"), policy.getCheckScope("/d3/switch1/node", cluster));
    }
  }

  @Test
  public void fallsBackToDefaultPolicyWithoutDataCenters() throws SCMException {
    OzoneConfiguration conf = createConf();
    conf.unset(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC);
    assertSame(PipelineChoosePolicyFactory.OZONE_SCM_PIPELINE_CHOOSE_POLICY_IMPL_DEFAULT,
        createPolicy(conf).getClass());
  }

  private static Node createDatanode(String name, String path) {
    return new NodeImpl(name, path, NetConstants.NODE_COST_DEFAULT);
  }
}
