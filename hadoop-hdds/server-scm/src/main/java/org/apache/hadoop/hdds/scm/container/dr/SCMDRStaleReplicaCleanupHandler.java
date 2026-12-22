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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.NodeState;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages retryable cleanup work for stale DR target replicas.
 */
final class SCMDRStaleReplicaCleanupHandler {
  private static final Logger LOG =
      LoggerFactory.getLogger(SCMDRStaleReplicaCleanupHandler.class);

  private final SCMDRReplicationConfig config;
  private final SCMDRStateManager stateManager;
  private final NodeManager nodeManager;
  private final SCMDRReplicationManager.CommandSink commandSink;

  SCMDRStaleReplicaCleanupHandler(SCMDRReplicationConfig config,
      SCMDRStateManager stateManager, NodeManager nodeManager,
      SCMDRReplicationManager.CommandSink commandSink) {
    this.config = Objects.requireNonNull(config, "config");
    this.stateManager = Objects.requireNonNull(stateManager, "stateManager");
    this.nodeManager = Objects.requireNonNull(nodeManager, "nodeManager");
    this.commandSink = Objects.requireNonNull(commandSink, "commandSink");
  }

  void createAndRetry(long containerID, DatanodeDetails staleDatanode,
      long staleEpoch, long supersedingEpoch,
      SCMDRStaleReplicaCleanup.Reason reason, long nowMillis) {
    SCMDRStaleReplicaCleanup cleanup = getOrCreate(containerID, staleDatanode,
        staleEpoch, supersedingEpoch, reason, nowMillis);
    if (cleanup != null) {
      retry(cleanup, nowMillis);
    }
  }

  int retryAll(long nowMillis) {
    int abandonLimit = config.getAssignmentAbandonLimit();
    int retried = 0;
    List<SCMDRStaleReplicaCleanup> abandonedCleanups = new ArrayList<>();
    for (SCMDRStaleReplicaCleanup cleanup :
        stateManager.getStaleReplicaCleanups()) {
      if (cleanup.getReason() == SCMDRStaleReplicaCleanup.Reason.ABANDONED) {
        abandonedCleanups.add(cleanup);
      } else if (retry(cleanup, nowMillis)) {
        retried++;
      }
    }
    abandonedCleanups.sort(Comparator
        .comparingInt((SCMDRStaleReplicaCleanup cleanup) ->
            cleanup.getLastCommandTime() == 0 ? 0 : 1)
        .thenComparingLong(SCMDRStaleReplicaCleanup::getLastCommandTime)
        .thenComparing(SCMDRStaleReplicaCleanup::getKey));
    int abandonRetries = 0;
    for (SCMDRStaleReplicaCleanup cleanup : abandonedCleanups) {
      if (abandonRetries >= abandonLimit) {
        break;
      }
      if (retry(cleanup, nowMillis)) {
        abandonRetries++;
        retried++;
      }
    }
    return retried;
  }

  boolean complete(DatanodeDetails datanode, long containerID,
      long assignmentEpoch) {
    String key = SCMDRStaleReplicaCleanup.key(containerID,
        datanode.getUuidString(), assignmentEpoch);
    if (stateManager.getStaleReplicaCleanup(key) == null) {
      return false;
    }
    try {
      stateManager.deleteStaleReplicaCleanup(key);
      return true;
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to delete stale DR cleanup row {}", key, e);
      return false;
    }
  }

  private SCMDRStaleReplicaCleanup getOrCreate(long containerID,
      DatanodeDetails staleDatanode, long staleEpoch, long supersedingEpoch,
      SCMDRStaleReplicaCleanup.Reason reason, long nowMillis) {
    String key = SCMDRStaleReplicaCleanup.key(containerID,
        staleDatanode.getUuidString(), staleEpoch);
    SCMDRStaleReplicaCleanup existing =
        stateManager.getStaleReplicaCleanup(key);
    if (existing != null) {
      return existing;
    }
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(
        containerID, staleDatanode, staleEpoch, supersedingEpoch, reason,
        nowMillis, nowMillis, 0L);
    try {
      stateManager.putStaleReplicaCleanup(cleanup.toProtobuf());
      return cleanup;
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to persist stale DR cleanup for container {} epoch {}",
          containerID, staleEpoch, e);
      return null;
    }
  }

  private boolean retry(SCMDRStaleReplicaCleanup cleanup, long nowMillis) {
    if (cleanup.getLastCommandTime() > 0 &&
        nowMillis - cleanup.getLastCommandTime() <
            config.getReconciliationInterval().toMillis()) {
      return false;
    }
    if (!canSendCleanup(cleanup)) {
      return false;
    }
    commandSink.send(cleanup.getStaleDatanode(),
        new DRCleanupStaleTargetContainerCommand(cleanup.getContainerID(),
            cleanup.getStaleAssignmentEpoch()));
    try {
      stateManager.putStaleReplicaCleanup(
          cleanup.withLastCommandTime(nowMillis).toProtobuf());
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to update stale DR cleanup command time for row {}",
          cleanup.getKey(), e);
    }
    return true;
  }

  private boolean canSendCleanup(SCMDRStaleReplicaCleanup cleanup) {
    DatanodeDetails datanode = cleanup.getStaleDatanode();
    try {
      NodeStatus status = nodeManager.getNodeStatus(datanode);
      // The abandoned DR task can keep polling until the datanode receives cleanup.
      return NodeStatus.inServiceHealthy().equals(status) ||
          (cleanup.getReason() == SCMDRStaleReplicaCleanup.Reason.ABANDONED && status != null &&
              status.isMaintenance() && status.getHealth() == NodeState.HEALTHY);
    } catch (NodeNotFoundException | RuntimeException e) {
      LOG.debug("Unable to get node status for stale DR cleanup target {}",
          datanode, e);
      return false;
    }
  }
}
