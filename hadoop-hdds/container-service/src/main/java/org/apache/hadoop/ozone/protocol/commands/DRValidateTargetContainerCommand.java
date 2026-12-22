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

import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRValidateTargetContainerCommandProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;

/**
 * SCM command telling a DR target to compare its closed replica with one
 * pinned closed source replica.
 */
public final class DRValidateTargetContainerCommand
    extends SCMCommand<DRValidateTargetContainerCommandProto> {
  private final long containerID;
  private final long assignmentEpoch;
  private final long finalBlockCommitSequenceId;
  private final DatanodeDetails source;
  private final DatanodeDetails target;

  public DRValidateTargetContainerCommand(long containerID,
      long assignmentEpoch, long finalBlockCommitSequenceId,
      DatanodeDetails source, DatanodeDetails target) {
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.finalBlockCommitSequenceId = finalBlockCommitSequenceId;
    this.source = source;
    this.target = target;
  }

  private DRValidateTargetContainerCommand(long containerID,
      long assignmentEpoch, long finalBlockCommitSequenceId,
      DatanodeDetails source, DatanodeDetails target, long id) {
    super(id);
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.finalBlockCommitSequenceId = finalBlockCommitSequenceId;
    this.source = source;
    this.target = target;
  }

  @Override
  public SCMCommandProto.Type getType() {
    return SCMCommandProto.Type.drValidateTargetContainerCommand;
  }

  @Override
  public DRValidateTargetContainerCommandProto getProto() {
    return DRValidateTargetContainerCommandProto.newBuilder()
        .setCmdId(getId())
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setFinalBlockCommitSequenceId(finalBlockCommitSequenceId)
        .setSource(source.getProtoBufMessage())
        .setTarget(target.getProtoBufMessage())
        .build();
  }

  public static DRValidateTargetContainerCommand getFromProtobuf(
      DRValidateTargetContainerCommandProto proto) {
    return new DRValidateTargetContainerCommand(proto.getContainerID(),
        proto.getAssignmentEpoch(),
        proto.getFinalBlockCommitSequenceId(),
        DatanodeDetails.getFromProtoBuf(proto.getSource()),
        DatanodeDetails.getFromProtoBuf(proto.getTarget()), proto.getCmdId());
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

  public DatanodeDetails getSource() {
    return source;
  }

  public DatanodeDetails getTarget() {
    return target;
  }
}
