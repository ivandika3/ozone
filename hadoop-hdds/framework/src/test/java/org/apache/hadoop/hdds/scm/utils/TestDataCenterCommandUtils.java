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

package org.apache.hadoop.hdds.scm.utils;

import static org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandType.CLEAR_AUTO_SHADOW;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Collections;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetShadowResponseProto;
import org.junit.jupiter.api.Test;

class TestDataCenterCommandUtils {

  @Test
  void preservesManualAutomaticAndEffectiveShadowLists() {
    DataCenterGetShadowResponseProto response =
        DataCenterCommandUtils.genGetShadowResponseProto(
            Collections.singletonList("dc1"),
            Collections.singletonList("dc2"),
            Arrays.asList("dc1", "dc2"));

    assertThat(DataCenterCommandUtils.getShadow(response))
        .containsExactly("dc1");
    assertThat(DataCenterCommandUtils.getAutoShadow(response))
        .containsExactly("dc2");
    assertThat(DataCenterCommandUtils.getEffectiveShadow(response))
        .containsExactly("dc1", "dc2");
  }

  @Test
  void buildsClearAutomaticShadowCommand() {
    DataCenterCommandRequestProto request =
        DataCenterCommandUtils.genClearAutoShadowCommand("dc1");

    assertThat(request.getType()).isEqualTo(CLEAR_AUTO_SHADOW);
    assertThat(request.getClearAutoShadowRequest().getDataCenter())
        .isEqualTo("dc1");
  }
}
