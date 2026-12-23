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

import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRCleanupSourceDeltasCommandProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;

/**
 * SCM command telling a source datanode to delete DR delta records after the
 * host replica has been promoted.
 */
public final class DRCleanupSourceDeltasCommand
    extends SCMCommand<DRCleanupSourceDeltasCommandProto> {
  private final long containerID;
  private final long assignmentEpoch;
  private final long sourceFinalBlockCommitSequenceId;

  public DRCleanupSourceDeltasCommand(long containerID,
      long assignmentEpoch,
      long sourceFinalBlockCommitSequenceId) {
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.sourceFinalBlockCommitSequenceId = sourceFinalBlockCommitSequenceId;
  }

  private DRCleanupSourceDeltasCommand(long containerID,
      long assignmentEpoch, long sourceFinalBlockCommitSequenceId, long id) {
    super(id);
    this.containerID = containerID;
    this.assignmentEpoch = assignmentEpoch;
    this.sourceFinalBlockCommitSequenceId = sourceFinalBlockCommitSequenceId;
  }

  @Override
  public SCMCommandProto.Type getType() {
    return SCMCommandProto.Type.drCleanupSourceDeltasCommand;
  }

  @Override
  public DRCleanupSourceDeltasCommandProto getProto() {
    return DRCleanupSourceDeltasCommandProto.newBuilder()
        .setCmdId(getId())
        .setContainerID(containerID)
        .setAssignmentEpoch(assignmentEpoch)
        .setSourceFinalBlockCommitSequenceId(sourceFinalBlockCommitSequenceId)
        .build();
  }

  public static DRCleanupSourceDeltasCommand getFromProtobuf(
      DRCleanupSourceDeltasCommandProto proto) {
    return new DRCleanupSourceDeltasCommand(proto.getContainerID(),
        proto.getAssignmentEpoch(),
        proto.getSourceFinalBlockCommitSequenceId(), proto.getCmdId());
  }

  public long getContainerID() {
    return containerID;
  }

  public long getAssignmentEpoch() {
    return assignmentEpoch;
  }

  public long getSourceFinalBlockCommitSequenceId() {
    return sourceFinalBlockCommitSequenceId;
  }
}
