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

import java.io.IOException;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;

/**
 * Shared replication-configuration rules for SCM DR allocation and pipeline creation.
 */
public final class SCMDRReplicationUtils {
  private SCMDRReplicationUtils() {
  }

  /**
   * Checks whether a replication configuration supports DR.
   *
   * @param replicationConfig replication configuration to check
   * @return true only for RATIS/THREE
   */
  public static boolean isSupportedReplicationConfig(ReplicationConfig replicationConfig) {
    return RatisReplicationConfig.hasFactor(replicationConfig, ReplicationFactor.THREE);
  }

  /**
   * Validates a replication configuration against effective DR eligibility.
   *
   * @param replicationConfig requested replication configuration
   * @param drEnabled effective DR eligibility, after the caller resolves cluster-level enablement
   * @throws IOException if DR is enabled for an unsupported replication configuration
   */
  public static void validateReplicationConfig(ReplicationConfig replicationConfig, boolean drEnabled)
      throws IOException {
    if (drEnabled && !isSupportedReplicationConfig(replicationConfig)) {
      throw new IOException("DR replication requires RATIS/THREE");
    }
  }
}
