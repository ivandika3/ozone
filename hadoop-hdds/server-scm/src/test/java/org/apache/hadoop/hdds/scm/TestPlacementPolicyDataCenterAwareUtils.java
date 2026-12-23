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

package org.apache.hadoop.hdds.scm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestPlacementPolicyDataCenterAwareUtils {

  @ParameterizedTest
  @CsvSource({"4, 2", "5, 3"})
  void validatesTopologyAndReturnsDataCenterLevel(int maxLevel, int expectedLevel) {
    NetworkTopology topology = mock(NetworkTopology.class);
    when(topology.getMaxLevel()).thenReturn(maxLevel);

    assertThat(PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(topology, "TestPolicy"))
        .isEqualTo(expectedLevel);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3})
  void rejectsTopologyWithoutDataCenterLevel(int maxLevel) {
    NetworkTopology topology = mock(NetworkTopology.class);
    when(topology.getMaxLevel()).thenReturn(maxLevel);

    assertThatThrownBy(() -> PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(topology, "TestPolicy"))
        .isInstanceOf(RuntimeException.class)
        .hasMessage("NetworkTopology level not correct for TestPolicy. "
            + "Need at least 4 levels (root/dc/rack/node), but found " + maxLevel + ".");
  }

  @Test
  void preservesUncheckedLookupForNonDataCenterTopology() {
    NetworkTopology topology = mock(NetworkTopology.class);
    when(topology.getMaxLevel()).thenReturn(3);

    assertThat(PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(topology)).isEqualTo(1);
  }
}
