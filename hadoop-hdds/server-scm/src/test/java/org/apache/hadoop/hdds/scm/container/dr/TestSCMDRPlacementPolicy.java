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

package org.apache.hadoop.hdds.scm.container.dr;

import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NetworkTopologyImpl;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests SCM DR target placement decisions.
 */
class TestSCMDRPlacementPolicy {
  private DataCenterManager dataCenterManager;
  private NetworkTopology cluster;

  @BeforeEach
  void setup() throws Exception {
    NodeSchema[] schemas = new NodeSchema[]
        {ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA};
    NodeSchemaManager.getInstance().init(schemas, true);
    cluster = new NetworkTopologyImpl(NodeSchemaManager.getInstance());
    dataCenterManager = mock(DataCenterManager.class);
    Map<String, java.util.List<String>> hostMap = new HashMap<>();
    hostMap.put("dc1", Collections.singletonList("dc2"));
    when(dataCenterManager.getHostMap()).thenReturn(hostMap);
    when(dataCenterManager.getShadow()).thenReturn(Collections.emptyList());
    when(dataCenterManager.getAutoShadow()).thenReturn(Collections.emptyList());
  }

  @Test
  void selectsTargetFromHostDataCenter() {
    DatanodeDetails source1 = datanode("/dc1/rack1");
    DatanodeDetails source2 = datanode("/dc1/rack2");
    DatanodeDetails target = datanode("/dc2/rack1");
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager,
        new RecordingChooser(Collections.singletonList(target)), cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Arrays.asList(source1, source2), Collections.singletonList(target));

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getTarget()).isEqualTo(target);
    assertThat(result.getSourceDataCenter()).isEqualTo("dc1");
    assertThat(result.getTargetDataCenter()).isEqualTo("dc2");
  }

  @Test
  void containerTargetPlacementDoesNotUsePipelineCountAllowance() throws IOException {
    DatanodeDetails source1 = datanode("/dc1/rack1");
    DatanodeDetails source2 = datanode("/dc1/rack2");
    DatanodeDetails target = datanode("/dc2/rack1");
    List<DatanodeDetails> sources = Arrays.asList(source1, source2);
    PlacementPolicy policy = mock(PlacementPolicy.class);
    when(policy.supportDR()).thenReturn(true);
    when(policy.chooseDatanodes(sources, sources, Collections.emptyList(),
        1, 0L, 123L)).thenReturn(Collections.singletonList(target));
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager, policy, cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        sources, Collections.singletonList(target), 123L);

    assertThat(subject.supportDR()).isTrue();
    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getTarget()).isEqualTo(target);
  }

  @Test
  void usesDataRecoveryPlacementPolicyToChooseTarget() {
    DatanodeDetails source1 = datanode("/dc1/rack1");
    DatanodeDetails source2 = datanode("/dc1/rack2");
    DatanodeDetails target = datanode("/dc2/rack1");
    DatanodeDetails nonHostTarget = datanode("/dc3/rack1");
    RecordingChooser chooser = new RecordingChooser(
        Collections.singletonList(target));
    SCMDRPlacementPolicy subject =
        new SCMDRPlacementPolicy(dataCenterManager, chooser, cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Arrays.asList(source1, source2),
        Arrays.asList(target, nonHostTarget), 123L);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getTarget()).isEqualTo(target);
    assertThat(chooser.usedNodes).containsExactly(source1, source2);
    assertThat(chooser.excludedNodes)
        .containsExactly(source1, source2, nonHostTarget);
    assertThat(chooser.favoredNodes).isEmpty();
    assertThat(chooser.nodesRequired).isEqualTo(1);
    assertThat(chooser.metadataSizeRequired).isZero();
    assertThat(chooser.dataSizeRequired).isEqualTo(123L);
  }

  @Test
  void rejectsPlacementFallbackOutsideHostDataCenter() {
    DatanodeDetails source = datanode("/dc1/rack1");
    DatanodeDetails hostTarget = datanode("/dc2/rack1");
    DatanodeDetails sourceFallbackTarget = datanode("/dc1/rack2");
    RecordingChooser chooser = new RecordingChooser(
        Collections.singletonList(sourceFallbackTarget));
    SCMDRPlacementPolicy subject =
        new SCMDRPlacementPolicy(dataCenterManager, chooser, cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Collections.singletonList(source), Collections.singletonList(hostTarget));

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("No eligible target");
    assertThat(chooser.excludedNodes).contains(source);
  }

  @Test
  void excludesTargetsOutsideCandidateSetFromPlacement() {
    DatanodeDetails source = datanode("/dc1/rack1");
    DatanodeDetails previousTarget = datanode("/dc2/rack1");
    DatanodeDetails candidateTarget = datanode("/dc2/rack2");
    RecordingChooser chooser = new RecordingChooser(
        Collections.singletonList(previousTarget));
    SCMDRPlacementPolicy subject =
        new SCMDRPlacementPolicy(dataCenterManager, chooser, cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Collections.singletonList(source),
        Collections.singletonList(candidateTarget));

    assertThat(chooser.excludedNodes).contains(previousTarget);
    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("No eligible target");
  }

  @Test
  void rejectsMixedSourceDataCenters() {
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager,
        new RecordingChooser(Collections.emptyList()), cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Arrays.asList(datanode("/dc1/rack1"), datanode("/dc3/rack1")),
        Collections.singletonList(datanode("/dc2/rack1")));

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("single source data center");
  }

  @Test
  void excludesShadowDataCenters() throws Exception {
    when(dataCenterManager.getShadow()).thenReturn(Collections.singletonList("dc2"));
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager,
        new RecordingChooser(Collections.emptyList()), cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Collections.singletonList(datanode("/dc1/rack1")),
        Collections.singletonList(datanode("/dc2/rack1")));

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("No eligible target");
  }

  @Test
  void pausesMappingWhenSourceDataCenterIsAutomaticallyShadowed() throws Exception {
    when(dataCenterManager.getAutoShadow()).thenReturn(Collections.singletonList("dc1"));
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager,
        new RecordingChooser(Collections.emptyList()), cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Collections.singletonList(datanode("/dc1/rack1")),
        Collections.singletonList(datanode("/dc2/rack1")));

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("automatically shadowed");
  }

  @Test
  void pausesMappingWhenAnyHostDataCenterIsAutomaticallyShadowed() throws Exception {
    Map<String, List<String>> hostMap = new HashMap<>();
    hostMap.put("dc1", Arrays.asList("dc2", "dc3"));
    when(dataCenterManager.getHostMap()).thenReturn(hostMap);
    when(dataCenterManager.getAutoShadow()).thenReturn(Collections.singletonList("dc3"));
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager,
        new RecordingChooser(Collections.emptyList()), cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Collections.singletonList(datanode("/dc1/rack1")),
        Collections.singletonList(datanode("/dc2/rack1")));

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("automatically shadowed");
  }

  @Test
  void doesNotFallbackWithoutHostMap() throws Exception {
    when(dataCenterManager.getHostMap()).thenReturn(Collections.emptyMap());
    SCMDRPlacementPolicy subject = new SCMDRPlacementPolicy(dataCenterManager,
        new RecordingChooser(Collections.emptyList()), cluster);

    SCMDRPlacementPolicy.Result result = subject.chooseTarget(
        Collections.singletonList(datanode("/dc1/rack1")),
        Collections.singletonList(datanode("/dc2/rack1")));

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReason()).contains("No host data center");
  }

  @Test
  void requiresDataRecoveryTargetChooser() {
    assertThatThrownBy(() -> new SCMDRPlacementPolicy(dataCenterManager,
        (SCMDRPlacementPolicy.DataRecoveryTargetChooser)null, cluster))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("dataRecoveryTargetChooser");
  }

  private DatanodeDetails datanode(String location) {
    DatanodeDetails datanode =
        MockDatanodeDetails.createDatanodeDetails(UUID.randomUUID().toString(), location);
    cluster.add(datanode);
    return datanode;
  }

  private static final class RecordingChooser
      implements SCMDRPlacementPolicy.DataRecoveryTargetChooser {
    private final List<DatanodeDetails> result;
    private List<DatanodeDetails> usedNodes;
    private List<DatanodeDetails> excludedNodes;
    private List<DatanodeDetails> favoredNodes;
    private int nodesRequired;
    private long metadataSizeRequired;
    private long dataSizeRequired;

    private RecordingChooser(List<DatanodeDetails> result) {
      this.result = result;
    }

    @Override
    @SuppressWarnings("checkstyle:HiddenField")
    public List<DatanodeDetails> choose(List<DatanodeDetails> usedNodes,
        List<DatanodeDetails> excludedNodes, List<DatanodeDetails> favoredNodes,
        int nodesRequired, long metadataSizeRequired, long dataSizeRequired) throws SCMException {
      this.usedNodes = new ArrayList<>(usedNodes);
      this.excludedNodes = new ArrayList<>(excludedNodes);
      this.favoredNodes = new ArrayList<>(favoredNodes);
      this.nodesRequired = nodesRequired;
      this.metadataSizeRequired = metadataSizeRequired;
      this.dataSizeRequired = dataSizeRequired;
      return result;
    }
  }
}
