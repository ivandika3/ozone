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

import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.NODEGROUP_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.REGION_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.PipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.PipelineRequestInformation;
import org.apache.hadoop.hdds.scm.ScmConfig;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetConstants;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.net.NodeImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelineID;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Test for scm pipeline choose policy factory.
 */
public class TestLocalitySensitivePipelineChoosePolicy {
  private static final ECReplicationConfig EC_REPLICATION_CONFIG =
      new ECReplicationConfig(3, 2);

  private NetworkTopology cluster;
  private Node[] dataNodes;
  private Random random = new Random();
  private OzoneConfiguration conf;
  private LocalitySensitivePipelineChoosePolicy policy;

  @BeforeEach
  public void setUpChoosePipelineIndexTests() throws SCMException {
    initialize(
        new NodeSchema[] {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA},
        new Node[] {
            createDatanode("1.1.1.1", "/d1/r1"),
            createDatanode("2.2.2.2", "/d1/r1"),
            createDatanode("3.3.3.3", "/d2/r1"),
            createDatanode("4.4.4.4", "/d2/r1")
        });
  }

  public void initialize(NodeSchema[] schemas, Node[] nodeArray) throws SCMException {
    NodeSchemaManager.getInstance().init(schemas, true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    dataNodes = nodeArray.clone();
    for (int i = 0; i < dataNodes.length; i++) {
      cluster.add(dataNodes[i]);
    }
    conf = new OzoneConfiguration();
    conf.setClass("hdds.scm.pipeline.choose.policy.impl",
        LocalitySensitivePipelineChoosePolicy.class,
        PipelineChoosePolicy.class);
    ScmConfig scmConfig = conf.getObject(ScmConfig.class);
    policy = (LocalitySensitivePipelineChoosePolicy) PipelineChoosePolicyFactory
        .getPolicy(null, scmConfig, conf, false);
  }

  public static Stream<Object[]> setupDatanodes() {
    Object[][] topologies = new Object[][]{
        {new NodeSchema[] {ROOT_SCHEMA, LEAF_SCHEMA},
            new Node[]{
                createDatanode("1.1.1.1", "/"),
                createDatanode("2.2.2.2", "/"),
                createDatanode("3.3.3.3", "/"),
                createDatanode("4.4.4.4", "/"),
                createDatanode("5.5.5.5", "/"),
                createDatanode("6.6.6.6", "/"),
                createDatanode("7.7.7.7", "/"),
                createDatanode("8.8.8.8", "/"),
            }},
        {new NodeSchema[] {ROOT_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA},
            new Node[]{
                createDatanode("1.1.1.1", "/r1"),
                createDatanode("2.2.2.2", "/r1"),
                createDatanode("3.3.3.3", "/r2"),
                createDatanode("4.4.4.4", "/r2"),
                createDatanode("5.5.5.5", "/r2"),
                createDatanode("6.6.6.6", "/r3"),
                createDatanode("7.7.7.7", "/r3"),
                createDatanode("8.8.8.8", "/r3"),
            }},
        {new NodeSchema[]
            {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA},
            new Node[]{
                createDatanode("1.1.1.1", "/d1/r1"),
                createDatanode("2.2.2.2", "/d1/r1"),
                createDatanode("3.3.3.3", "/d1/r2"),
                createDatanode("4.4.4.4", "/d1/r2"),
                createDatanode("5.5.5.5", "/d1/r2"),
                createDatanode("6.6.6.6", "/d2/r3"),
                createDatanode("7.7.7.7", "/d2/r3"),
                createDatanode("8.8.8.8", "/d2/r3"),
            }},
        {new NodeSchema[] {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA,
            NODEGROUP_SCHEMA, LEAF_SCHEMA},
            new Node[]{
                createDatanode("1.1.1.1", "/d1/r1/ng1"),
                createDatanode("2.2.2.2", "/d1/r1/ng1"),
                createDatanode("3.3.3.3", "/d1/r2/ng2"),
                createDatanode("4.4.4.4", "/d1/r2/ng2"),
                createDatanode("5.5.5.5", "/d1/r2/ng3"),
                createDatanode("6.6.6.6", "/d2/r3/ng3"),
                createDatanode("7.7.7.7", "/d2/r3/ng3"),
                createDatanode("8.8.8.8", "/d2/r3/ng3"),
                createDatanode("9.9.9.9", "/d3/r1/ng1"),
                createDatanode("10.10.10.10", "/d3/r1/ng1"),
                createDatanode("11.11.11.11", "/d3/r1/ng1"),
                createDatanode("12.12.12.12", "/d3/r2/ng2"),
                createDatanode("13.13.13.13", "/d3/r2/ng2"),
                createDatanode("14.14.14.14", "/d4/r1/ng1"),
                createDatanode("15.15.15.15", "/d4/r1/ng1"),
                createDatanode("16.16.16.16", "/d4/r1/ng1"),
                createDatanode("17.17.17.17", "/d4/r1/ng2"),
                createDatanode("18.18.18.18", "/d4/r1/ng2"),
                createDatanode("19.19.19.19", "/d4/r1/ng3"),
                createDatanode("20.20.20.20", "/d4/r1/ng3"),
            }},
        {new NodeSchema[] {ROOT_SCHEMA, REGION_SCHEMA, DATACENTER_SCHEMA,
            RACK_SCHEMA, NODEGROUP_SCHEMA, LEAF_SCHEMA},
            new Node[]{
                createDatanode("1.1.1.1", "/d1/rg1/r1/ng1"),
                createDatanode("2.2.2.2", "/d1/rg1/r1/ng1"),
                createDatanode("3.3.3.3", "/d1/rg1/r1/ng2"),
                createDatanode("4.4.4.4", "/d1/rg1/r1/ng1"),
                createDatanode("5.5.5.5", "/d1/rg1/r1/ng1"),
                createDatanode("6.6.6.6", "/d1/rg1/r1/ng2"),
                createDatanode("7.7.7.7", "/d1/rg1/r1/ng2"),
                createDatanode("8.8.8.8", "/d1/rg1/r1/ng2"),
                createDatanode("9.9.9.9", "/d1/rg1/r1/ng2"),
                createDatanode("10.10.10.10", "/d1/rg1/r1/ng2"),
                createDatanode("11.11.11.11", "/d1/rg1/r2/ng1"),
                createDatanode("12.12.12.12", "/d1/rg1/r2/ng1"),
                createDatanode("13.13.13.13", "/d1/rg1/r2/ng1"),
                createDatanode("14.14.14.14", "/d1/rg1/r2/ng1"),
                createDatanode("15.15.15.15", "/d1/rg1/r2/ng1"),
                createDatanode("16.16.16.16", "/d1/rg1/r2/ng2"),
                createDatanode("17.17.17.17", "/d1/rg1/r2/ng2"),
                createDatanode("18.18.18.18", "/d1/rg1/r2/ng2"),
                createDatanode("19.19.19.19", "/d1/rg1/r2/ng2"),
                createDatanode("20.20.20.20", "/d1/rg1/r2/ng2"),
                createDatanode("21.21.21.21", "/d2/rg1/r2/ng1"),
                createDatanode("22.22.22.22", "/d2/rg1/r2/ng1"),
                createDatanode("23.23.23.23", "/d2/rg2/r2/ng1"),
                createDatanode("24.24.24.24", "/d2/rg2/r2/ng1"),
                createDatanode("25.25.25.25", "/d2/rg2/r2/ng1"),
            }}
    };
    return Arrays.stream(topologies);
  }

  @ParameterizedTest
  @MethodSource("setupDatanodes")
  @Timeout(value = 300, unit = TimeUnit.SECONDS)
  public void testClientNode(NodeSchema[] schemas, Node[] nodeArray) throws SCMException {
    initialize(schemas, nodeArray);

    String location = "";
    Assertions.assertNotNull(policy.getCheckScope(location, cluster));
    Assertions.assertEquals(policy.getCheckScope(location, cluster),
        cluster.getNode("/"));

    location = "/";
    Assertions.assertNotNull(policy.getCheckScope(location, cluster));
    Assertions.assertEquals(policy.getCheckScope(location, cluster),
        cluster.getNode("/"));

    location = "/switch1";
    Assertions.assertNotNull(policy.getCheckScope(location, cluster));
    Assertions.assertEquals(policy.getCheckScope(location, cluster),
        cluster.getNode("/"));

    location = "switch1";
    Assertions.assertNotNull(policy.getCheckScope(location, cluster));
    Assertions.assertEquals(policy.getCheckScope(location, cluster),
        cluster.getNode("/"));

    if (cluster.getNode("/d1") != null) {
      location = "/d1/switch1/node";
      Assertions.assertNotNull(policy.getCheckScope(location, cluster));
      Assertions.assertEquals(policy.getCheckScope(location, cluster),
          cluster.getNode("/d1"));
    }
  }

  private static Node createDatanode(String name, String path) {
    return new NodeImpl(name, path, NetConstants.NODE_COST_DEFAULT);
  }

  @Test
  public void testChoosePipelineIndexPrefersClientLocality() {
    Pipeline p1 = createPipelineWithNodeLocations("/d4/r1", "/d4/r2", "/d4/r3"); // index 0
    Pipeline p2 = createPipelineWithNodeLocations("/d3/r1", "/d3/r2", "/d3/r3");
    Pipeline p3 = createPipelineWithNodeLocations("/d2/r1", "/d2/r2", "/d1/r3");
    Pipeline p4 = createPipelineWithNodeLocations("/d2/r1", "/d2/r2", "/d3/r3");
    Pipeline p5 = createPipelineWithNodeLocations("/d2/r1", "/d2/r2", "/d2/r3"); // index 4
    Pipeline p6 = createPipelineWithNodeLocations("/d2/r4", "/d2/r5", "/d2/r6");
    Pipeline p7 = createPipelineWithNodeLocations("/d1/r1", "/d1/r2", "/d1/r3"); // index 6
    Pipeline p8 = createPipelineWithNodeLocations("/d1/r4", "/d1/r5", "/d1/r6");
    List<Pipeline> pipelines = Arrays.asList(p1, p2, p3, p4, p5, p6, p7, p8);
    List<Integer> d2PipelinesIndex = Arrays.asList(4, 5);
    List<Integer> d1PipelinesIndex = Arrays.asList(6, 7);

    for (int i = 0; i < 10; i++) {
      PipelineRequestInformation d1Client = PipelineRequestInformation.Builder
          .getBuilder()
          .setSize(1024L)
          .setNetworkLocation("/d1/r9")
          .build();
      int index1 = policy.choosePipelineIndex(pipelines, d1Client, cluster);
      Assertions.assertTrue(d1PipelinesIndex.contains(index1));

      PipelineRequestInformation d2Client = PipelineRequestInformation.Builder
          .getBuilder()
          .setSize(1024L)
          .setNetworkLocation("/d2/r9")
          .build();
      int index2 = policy.choosePipelineIndex(pipelines, d2Client, cluster);
      Assertions.assertTrue(d2PipelinesIndex.contains(index2));
    }

  }

  @Test
  public void testChoosePipelineIndexFallsBackToRootForUnknownLocation() {
    Pipeline p1 = createPipelineWithNodeLocations("/d1/r1", "/d1/r1", "/d1/r2");
    Pipeline p2 = createPipelineWithNodeLocations("/d2/r1", "/d2/r1", "/d2/r2");
    List<Pipeline> pipelines = Arrays.asList(p1, p2);

    PipelineRequestInformation pri = PipelineRequestInformation.Builder
        .getBuilder()
        .setSize(1024L)
        .setNetworkLocation("bad/location")
        .build();
    int index = policy.choosePipelineIndex(pipelines, pri, cluster);

    Assertions.assertTrue(index >= 0 && index < pipelines.size());
  }

  @Test
  public void testChoosePipelineIndexWithoutLocationUsesRandomPolicy() {
    Pipeline p1 = createPipelineWithNodeLocations("/d1/r1", "/d1/r1", "/d1/r2");
    Pipeline p2 = createPipelineWithNodeLocations("/d2/r1", "/d2/r1", "/d2/r2");
    List<Pipeline> pipelines = Arrays.asList(p1, p2);

    PipelineRequestInformation pri = PipelineRequestInformation.Builder
        .getBuilder()
        .setSize(1024L)
        .build();
    int index = policy.choosePipelineIndex(pipelines, pri, cluster);

    Assertions.assertTrue(index >= 0 && index < pipelines.size());
  }

  private Pipeline createPipelineWithNodeLocations(String... nodeLocations) {
    List<DatanodeDetails> nodes = new ArrayList<>();
    for (String nodeLocation : nodeLocations) {
      DatanodeDetails datanode = DatanodeDetails.newBuilder()
          .setUuid(UUID.randomUUID())
          .setIpAddress(random.nextInt(256) + "." + random.nextInt(256) + "."
              + random.nextInt(256) + "." + random.nextInt(256))
          .setHostName(UUID.randomUUID().toString())
          .setNetworkLocation(nodeLocation)
          .build();
      nodes.add(datanode);
    }

    return Pipeline.newBuilder()
        .setId(PipelineID.randomId())
        .setReplicationConfig(EC_REPLICATION_CONFIG)
        .setState(Pipeline.PipelineState.OPEN)
        .setNodes(nodes)
        .build();
  }
}
