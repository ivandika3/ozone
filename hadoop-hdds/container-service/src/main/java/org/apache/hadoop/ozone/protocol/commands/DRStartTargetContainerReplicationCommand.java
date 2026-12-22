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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.DatanodeDetailsProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRStartTargetContainerReplicationCommandProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.SCMCommandProto;

/**
 * SCM command telling the target datanode to pull DR deltas from a source.
 */
public final class DRStartTargetContainerReplicationCommand
    extends SCMCommand<DRStartTargetContainerReplicationCommandProto> {
  private final long containerID;
  private final List<DatanodeDetails> sources;
  private final DatanodeDetails target;
  private final long assignmentEpoch;

  public DRStartTargetContainerReplicationCommand(long containerID,
      DatanodeDetails source, DatanodeDetails target, long assignmentEpoch) {
    this(containerID, Collections.singletonList(source), target, assignmentEpoch);
  }

  public DRStartTargetContainerReplicationCommand(long containerID,
      List<DatanodeDetails> sources, DatanodeDetails target, long assignmentEpoch) {
    this.containerID = containerID;
    this.sources = Collections.unmodifiableList(new ArrayList<>(sources));
    this.target = target;
    this.assignmentEpoch = assignmentEpoch;
  }

  private DRStartTargetContainerReplicationCommand(long containerID,
      List<DatanodeDetails> sources, DatanodeDetails target, long id,
      long assignmentEpoch) {
    super(id);
    this.containerID = containerID;
    this.sources = Collections.unmodifiableList(new ArrayList<>(sources));
    this.target = target;
    this.assignmentEpoch = assignmentEpoch;
  }

  @Override
  public SCMCommandProto.Type getType() {
    return SCMCommandProto.Type.drStartTargetContainerReplicationCommand;
  }

  @Override
  public DRStartTargetContainerReplicationCommandProto getProto() {
    return DRStartTargetContainerReplicationCommandProto.newBuilder()
        .setCmdId(getId())
        .setContainerID(containerID)
        .addAllSources(sources.stream()
            .map(DatanodeDetails::getProtoBufMessage)
            .collect(Collectors.toList()))
        .setTarget(target.getProtoBufMessage())
        .setAssignmentEpoch(assignmentEpoch)
        .build();
  }

  public static DRStartTargetContainerReplicationCommand getFromProtobuf(
      DRStartTargetContainerReplicationCommandProto proto) {
    List<DatanodeDetails> sources = new ArrayList<>();
    for (DatanodeDetailsProto source : proto.getSourcesList()) {
      sources.add(DatanodeDetails.getFromProtoBuf(source));
    }
    return new DRStartTargetContainerReplicationCommand(
        proto.getContainerID(),
        sources,
        DatanodeDetails.getFromProtoBuf(proto.getTarget()),
        proto.getCmdId(),
        proto.getAssignmentEpoch());
  }

  public long getContainerID() {
    return containerID;
  }

  public DatanodeDetails getSource() {
    return sources.get(0);
  }

  public List<DatanodeDetails> getSources() {
    return sources;
  }

  public DatanodeDetails getTarget() {
    return target;
  }

  public long getAssignmentEpoch() {
    return assignmentEpoch;
  }
}
