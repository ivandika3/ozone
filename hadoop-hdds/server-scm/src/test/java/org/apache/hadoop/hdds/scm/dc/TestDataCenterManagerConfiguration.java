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

package org.apache.hadoop.hdds.scm.dc;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterManagerConfigurationProto;
import org.junit.jupiter.api.Test;

class TestDataCenterManagerConfiguration {

  @Test
  void copyIsDetachedFromOriginalConfiguration() {
    List<String> hostDataCenters =
        new ArrayList<>(Collections.singletonList("dc2"));
    Map<String, List<String>> hostMap = new HashMap<>();
    hostMap.put("dc1", hostDataCenters);
    DataCenterManagerConfiguration configuration =
        new DataCenterManagerConfiguration();
    configuration.setHostMap(hostMap);
    configuration.setShadow(Collections.singletonList("dc3"));
    configuration.setAutoShadow(Collections.singletonList("dc4"));

    DataCenterManagerConfiguration copy = configuration.copy();
    hostDataCenters.add("dc5");
    configuration.setShadow(Collections.singletonList("dc6"));
    configuration.setAutoShadow(Collections.singletonList("dc7"));

    assertThat(copy.getHostMap()).containsEntry(
        "dc1", Collections.singletonList("dc2"));
    assertThat(copy.getShadow()).containsExactly("dc3");
    assertThat(copy.getAutoShadow()).containsExactly("dc4");
  }

  @Test
  void preservesManualAndAutomaticShadowOwnership() {
    DataCenterManagerConfiguration configuration =
        new DataCenterManagerConfiguration();
    configuration.setShadow(Arrays.asList("dc1", "dc2"));
    configuration.setAutoShadow(Arrays.asList("dc2", "dc3"));

    DataCenterManagerConfigurationProto proto =
        configuration.toProtobufBuilder().build();

    assertThat(proto.getShadowDcList()).containsExactly("dc1", "dc2");
    assertThat(proto.getAutoShadowDcList()).containsExactly("dc2", "dc3");

    DataCenterManagerConfiguration restored =
        DataCenterManagerConfiguration.fromProtobuf(proto);
    assertThat(restored.getShadow()).containsExactly("dc1", "dc2");
    assertThat(restored.getAutoShadow()).containsExactly("dc2", "dc3");
    assertThat(restored.getEffectiveShadow())
        .containsExactly("dc1", "dc2", "dc3");
  }

  @Test
  void readsLegacyConfigurationWithoutAutomaticShadow() {
    DataCenterManagerConfigurationProto proto =
        DataCenterManagerConfigurationProto.newBuilder()
            .addShadowDc("dc1")
            .build();

    DataCenterManagerConfiguration restored =
        DataCenterManagerConfiguration.fromProtobuf(proto);

    assertThat(restored.getShadow()).containsExactly("dc1");
    assertThat(restored.getAutoShadow()).isEqualTo(Collections.emptyList());
    assertThat(restored.getEffectiveShadow()).containsExactly("dc1");
  }
}
