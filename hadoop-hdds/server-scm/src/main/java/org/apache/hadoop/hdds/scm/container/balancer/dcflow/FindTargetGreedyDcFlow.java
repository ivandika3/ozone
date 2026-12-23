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

package org.apache.hadoop.hdds.scm.container.balancer.dcflow;

import jakarta.annotation.Nullable;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.PlacementPolicyValidateProxy;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.balancer.FindTargetGreedyByUsageInfo;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManager;
import org.apache.hadoop.hdds.scm.node.NodeManager;

/**
 * Finds the least used target datanode of the target data center for a
 * container move, skipping the moves that would break an active DR
 * assignment of the container.
 */
public class FindTargetGreedyDcFlow extends FindTargetGreedyByUsageInfo {

  private final SCMDRReplicationManager drReplicationManager;

  public FindTargetGreedyDcFlow(ContainerManager containerManager,
      PlacementPolicyValidateProxy placementPolicyValidateProxy, NodeManager nodeManager,
      @Nullable SCMDRReplicationManager drReplicationManager) {
    super(containerManager, placementPolicyValidateProxy, nodeManager);
    this.drReplicationManager = drReplicationManager;
  }

  @Override
  protected boolean canMoveReplica(ContainerInfo containerInfo, DatanodeDetails source, DatanodeDetails target) {
    return drReplicationManager == null || drReplicationManager.canMoveReplica(containerInfo, source, target);
  }
}
