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

package org.apache.hadoop.ozone.protocol.commands;

import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRPromoteTargetContainerCommandProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;

/**
 * SCM command telling a DR target datanode to promote a caught-up target
 * replica into a normal closed replica.
 */
public final class DRPromoteTargetContainerCommand
    extends SCMCommand<DRPromoteTargetContainerCommandProto> {
  private final long containerID;
  private final long assignmentEpoch;
  private final long finalBlockCommitSequenceId;

  public DRPromoteTargetContainerCommand(long containerID,
      long assignmentEpoch, long finalBlockCommitSequenceId) {
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.finalBlockCommitSequenceId = finalBlockCommitSequenceId;
  }

  private DRPromoteTargetContainerCommand(long containerID,
      long assignmentEpoch, long finalBlockCommitSequenceId, long id) {
    super(id);
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.finalBlockCommitSequenceId = finalBlockCommitSequenceId;
  }

  @Override
  public SCMCommandProto.Type getType() {
    return SCMCommandProto.Type.drPromoteTargetContainerCommand;
  }

  @Override
  public DRPromoteTargetContainerCommandProto getProto() {
    return DRPromoteTargetContainerCommandProto.newBuilder()
        .setCmdId(getId())
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setFinalBlockCommitSequenceId(finalBlockCommitSequenceId)
        .build();
  }

  public static DRPromoteTargetContainerCommand getFromProtobuf(
      DRPromoteTargetContainerCommandProto proto) {
    return new DRPromoteTargetContainerCommand(proto.getContainerID(),
        proto.getAssignmentEpoch(), proto.getFinalBlockCommitSequenceId(),
        proto.getCmdId());
  }

  public long getContainerID() {
    return containerID;
  }

  public long getAssignmentEpoch() {
    return assignmentEpoch;
  }

  public long getFinalBlockCommitSequenceId() {
    return finalBlockCommitSequenceId;
  }
}
