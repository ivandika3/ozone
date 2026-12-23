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

import static org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDataCenterAware.DC_REPLICA_HARD_TARGET;
import static org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDataRecovery.HOST_DC_HARD_TARGET;
import static org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDataRecovery.SOURCE_DC_HARD_TARGET;

import java.util.List;
import org.apache.hadoop.hdds.scm.ContainerPlacementStatus;

/**
 *  Simple Status object to check if a container is replicated across enough
 *  racks and matches the Multi-DC rules.
 *  DC rule: all replicas of a container should be in one DC.
 */
public class ContainerPlacementStatusDataRecovery
    implements ContainerPlacementStatus {

  private int sourceDcCnt;
  private int hostDcCnt;
  private String sourceDc;
  private List<String> hostDcs;
  private boolean hostDcInShadow;
  private boolean hasHostDc;

  public ContainerPlacementStatusDataRecovery(int sourceDcCnt, int hostDcCnt,
      String sourceDc, List<String> hostDcs, boolean hostDcInShadow) {
    this.sourceDcCnt = sourceDcCnt;
    this.hostDcCnt = hostDcCnt;
    this.sourceDc = sourceDc;
    this.hostDcs = hostDcs;
    this.hostDcInShadow = hostDcInShadow;
    this.hasHostDc = !hostDcs.isEmpty();
  }

  @Override
  public boolean isPolicySatisfied() {
    if (hasHostDc) {
      return sourceDcCnt >= SOURCE_DC_HARD_TARGET &&
          (hostDcCnt >= HOST_DC_HARD_TARGET || hostDcInShadow);
    } else {
      return sourceDcCnt >= DC_REPLICA_HARD_TARGET;
    }
  }

  @Override
  public String misReplicatedReason() {
    if (isPolicySatisfied()) {
      return null;
    }

    String reason = "The container is mis-replicated because ";
    if (hasHostDc) {
      if (sourceDcCnt < SOURCE_DC_HARD_TARGET) {
        reason += "replicas count in source DC is: " + sourceDcCnt +
            " != requiredReplica: " + SOURCE_DC_HARD_TARGET +
            " in source DC: " + sourceDc + ".";
      }
      if (hostDcCnt < HOST_DC_HARD_TARGET && !hostDcInShadow) {
        reason += "replicas count in host DC is: " + hostDcCnt +
            " != requiredReplica: " + HOST_DC_HARD_TARGET +
            " in host DC: " + hostDcs + ".";
      }
    } else {
      reason += "replicas count in source DC is: " + sourceDcCnt +
          " != requiredReplica: " + DC_REPLICA_HARD_TARGET +
          " in source DC: " + sourceDc + ".";
    }
    return reason;
  }

  @Override
  public int misReplicationCount() {
    if (isPolicySatisfied()) {
      return 0;
    }
    int misRep = 0;
    if (hasHostDc) {
      if (sourceDcCnt < SOURCE_DC_HARD_TARGET) {
        misRep += SOURCE_DC_HARD_TARGET - sourceDcCnt;
      }
      if (!hostDcInShadow && hostDcCnt < HOST_DC_HARD_TARGET) {
        misRep += HOST_DC_HARD_TARGET;
      }
    } else {
      misRep = DC_REPLICA_HARD_TARGET - sourceDcCnt;
    }
    return misRep;
  }

  @Override
  public int expectedPlacementCount() {
    return DC_REPLICA_HARD_TARGET;
  }

  @Override
  public int actualPlacementCount() {
    int actual = 0;
    actual += sourceDcCnt;
    if (hasHostDc && hostDcInShadow) {
      actual += 1;
    }
    return actual;
  }
}
