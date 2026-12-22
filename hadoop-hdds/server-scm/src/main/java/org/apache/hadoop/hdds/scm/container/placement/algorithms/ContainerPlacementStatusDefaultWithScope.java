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

package org.apache.hadoop.hdds.scm.container.placement.algorithms;

import java.util.List;

/**
 * Container placement status combining:
 * 1) ContainerPlacementStatusDefault rack constraints, and
 * 2) scope constraints (eg preferred DC must contain all required replicas).
 */
public class ContainerPlacementStatusDefaultWithScope
    extends ContainerPlacementStatusDefault {

  private final String scope;
  private final int currentReplicasUnderScope;
  private final int requiredReplicas;

  @SuppressWarnings("checkstyle:ParameterNumber")
  public ContainerPlacementStatusDefaultWithScope(int currentRacks,
      int requiredRacks, int totalRacks, int maxReplicasPerRack,
      List<Integer> rackReplicaCnts, String scope,
      int currentReplicasUnderScope, int requiredReplicas) {
    super(currentRacks, requiredRacks, totalRacks, maxReplicasPerRack,
        rackReplicaCnts);
    this.scope = scope;
    this.currentReplicasUnderScope = currentReplicasUnderScope;
    this.requiredReplicas = requiredReplicas;
  }

  @Override
  public boolean isPolicySatisfied() {
    return currentReplicasUnderScope >= requiredReplicas && super.isPolicySatisfied();
  }

  @Override
  public String misReplicatedReason() {
    if (isPolicySatisfied()) {
      return null;
    }
    if (currentReplicasUnderScope < requiredReplicas) {
      return "The container is mis-replicated because currentReplica: "
          + currentReplicasUnderScope + " != requiredReplica: " + requiredReplicas
          + " in scope " + scope + ".";
    }
    return super.misReplicatedReason();
  }

  @Override
  public int misReplicationCount() {
    if (isPolicySatisfied()) {
      return 0;
    }
    return Math.max(requiredReplicas - currentReplicasUnderScope,
        super.misReplicationCount());
  }
}
