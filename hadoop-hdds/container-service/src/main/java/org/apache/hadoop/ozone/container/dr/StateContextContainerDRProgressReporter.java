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

package org.apache.hadoop.ozone.container.dr;

import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.ozone.container.common.statemachine.StateContext;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.util.Time;

/**
 * Publishes DR progress as incremental datanode heartbeat reports.
 */
public class StateContextContainerDRProgressReporter
    implements ContainerDRProgressReporter {
  private final StateContext context;

  public StateContextContainerDRProgressReporter(StateContext context) {
    this.context = context;
  }

  @Override
  public void report(DRStartTargetContainerReplicationCommand command,
      long durableBlockCommitSequenceId, long sourceBlockCommitSequenceId,
      long latestSourcePutBlockTime, long oldestUnrecoveredPutBlockTime,
      ContainerDRTargetTask.State state, String message) {
    DRContainerReplicationReportProto.Builder builder =
        DRContainerReplicationReportProto.newBuilder()
            .setContainerID(command.getContainerID())
            .setSource(command.getSource().getProtoBufMessage())
            .setTarget(command.getTarget().getProtoBufMessage())
            .setAssignmentEpoch(command.getAssignmentEpoch())
            .setDurableBlockCommitSequenceId(durableBlockCommitSequenceId)
            .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
            .setReportTime(Time.now())
            .setStatus(toProtoStatus(state));
    if (latestSourcePutBlockTime > 0) {
      builder.setLatestSourcePutBlockTime(latestSourcePutBlockTime);
    }
    if (oldestUnrecoveredPutBlockTime > 0) {
      builder.setOldestUnrecoveredPutBlockTime(
          oldestUnrecoveredPutBlockTime);
    }
    if (message != null && !message.isEmpty()) {
      builder.setMessage(message);
      if (state == ContainerDRTargetTask.State.FALLBACK_REQUIRED ||
          state == ContainerDRTargetTask.State.REASSIGNMENT_REQUIRED ||
          state == ContainerDRTargetTask.State.STREAMING) {
        builder.setFailureCode(message);
      }
    }
    context.addIncrementalDRContainerReplicationReport(builder.build());
  }

  private static DRContainerReplicationReportProto.Status toProtoStatus(
      ContainerDRTargetTask.State state) {
    switch (state) {
    case STREAMING:
      return DRContainerReplicationReportProto.Status.STREAMING;
    case NO_NEW_DELTAS:
      return DRContainerReplicationReportProto.Status.NO_NEW_DELTAS;
    case FALLBACK_REQUIRED:
      return DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED;
    case REASSIGNMENT_REQUIRED:
      return DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED;
    case CAUGHT_UP_CLOSED:
      return DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED;
    case IDLE:
      return DRContainerReplicationReportProto.Status.CAUGHT_UP;
    case FAILED:
      return DRContainerReplicationReportProto.Status.FAILED;
    case CANCELLED:
    default:
      return DRContainerReplicationReportProto.Status.UNKNOWN;
    }
  }
}
