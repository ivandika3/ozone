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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.client.ECReplicationConfig;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.StandaloneReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestSCMDRReplicationUtils {
  @ParameterizedTest
  @MethodSource("replicationConfigs")
  void supportsOnlyRatisThree(ReplicationConfig replicationConfig, boolean supported) {
    assertEquals(supported, SCMDRReplicationUtils.isSupportedReplicationConfig(replicationConfig));
  }

  @ParameterizedTest
  @MethodSource("replicationConfigs")
  void nonDrAllocationDoesNotRestrictReplicationConfig(ReplicationConfig replicationConfig, boolean supported) {
    assertDoesNotThrow(() -> SCMDRReplicationUtils.validateReplicationConfig(replicationConfig, false));
  }

  @ParameterizedTest
  @MethodSource("replicationConfigs")
  void validatesEffectiveDrEligibility(ReplicationConfig replicationConfig, boolean supported) {
    if (supported) {
      assertDoesNotThrow(() -> SCMDRReplicationUtils.validateReplicationConfig(replicationConfig, true));
    } else {
      IOException failure = assertThrows(IOException.class,
          () -> SCMDRReplicationUtils.validateReplicationConfig(replicationConfig, true));
      assertEquals("DR replication requires RATIS/THREE", failure.getMessage());
    }
  }

  private static Stream<Arguments> replicationConfigs() {
    return Stream.of(
        Arguments.of(RatisReplicationConfig.getInstance(ReplicationFactor.ONE), false),
        Arguments.of(RatisReplicationConfig.getInstance(ReplicationFactor.THREE), true),
        Arguments.of(StandaloneReplicationConfig.getInstance(ReplicationFactor.ONE), false),
        Arguments.of(StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE), false),
        Arguments.of(new ECReplicationConfig(3, 2), false),
        Arguments.of(new ECReplicationConfig(1, 2), false));
  }
}
