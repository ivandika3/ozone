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

import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto2Codec;

/**
 * Persisted cleanup work for a DR target replica superseded by a newer
 * assignment epoch or left behind by an abandoned assignment.
 *
 * <p>This is not embedded in the current assignment or progress checkpoint
 * because stale cleanup has a different lifecycle. The cleanup can remain
 * pending after the current assignment promoted or is removed, and repeated
 * reassignments can create multiple stale replicas for the same container on
 * different datanodes or epochs.
 */
public final class SCMDRStaleReplicaCleanup {
  private static final Codec<SCMDRStaleReplicaCleanup> CODEC =
      new DelegatedCodec<>(
          Proto2Codec.get(SCMDRProtocol.SCMDRStaleReplicaCleanupProto
              .getDefaultInstance()),
          SCMDRStaleReplicaCleanup::fromProtobuf,
          SCMDRStaleReplicaCleanup::toProtobuf,
          SCMDRStaleReplicaCleanup.class, DelegatedCodec.CopyType.SHALLOW);

  private final long containerID;
  private final DatanodeDetails staleDatanode;
  private final long staleAssignmentEpoch;
  private final long supersedingAssignmentEpoch;
  private final Reason reason;
  private final String message;
  private final long createdTime;
  private final long updatedTime;
  private final long lastCommandTime;

  @SuppressWarnings("checkstyle:ParameterNumber")
  public SCMDRStaleReplicaCleanup(long containerID,
      DatanodeDetails staleDatanode, long staleAssignmentEpoch,
      long supersedingAssignmentEpoch, Reason reason, long createdTime,
      long updatedTime, long lastCommandTime) {
    this(containerID, staleDatanode, staleAssignmentEpoch, supersedingAssignmentEpoch,
        reason, createdTime, updatedTime, lastCommandTime, "");
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public SCMDRStaleReplicaCleanup(long containerID,
      DatanodeDetails staleDatanode, long staleAssignmentEpoch,
      long supersedingAssignmentEpoch, Reason reason, long createdTime,
      long updatedTime, long lastCommandTime, String message) {
    this.containerID = containerID;
    this.staleDatanode = staleDatanode;
    this.staleAssignmentEpoch = staleAssignmentEpoch;
    this.supersedingAssignmentEpoch = supersedingAssignmentEpoch;
    this.reason = reason;
    this.message = message;
    this.createdTime = createdTime;
    this.updatedTime = updatedTime;
    this.lastCommandTime = lastCommandTime;
  }

  public String getKey() {
    return key(containerID, staleDatanode.getUuidString(),
        staleAssignmentEpoch);
  }

  public static String key(long containerID, String staleDatanodeUuid,
      long staleAssignmentEpoch) {
    return containerID + "#" + staleDatanodeUuid + "#" + staleAssignmentEpoch;
  }

  public SCMDRStaleReplicaCleanup withLastCommandTime(long now) {
    return new SCMDRStaleReplicaCleanup(containerID, staleDatanode,
        staleAssignmentEpoch, supersedingAssignmentEpoch, reason, createdTime,
        now, now, message);
  }

  public SCMDRProtocol.SCMDRStaleReplicaCleanupProto toProtobuf() {
    return SCMDRProtocol.SCMDRStaleReplicaCleanupProto.newBuilder()
        .setContainerID(containerID)
        .setStaleDatanode(staleDatanode.getProtoBufMessage())
        .setStaleAssignmentEpoch(staleAssignmentEpoch)
        .setSupersedingAssignmentEpoch(supersedingAssignmentEpoch)
        .setReason(toProtoReason(reason))
        .setCreatedTime(createdTime)
        .setUpdatedTime(updatedTime)
        .setLastCommandTime(lastCommandTime)
        .setMessage(message)
        .build();
  }

  public static SCMDRStaleReplicaCleanup fromProtobuf(
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto proto) {
    return new SCMDRStaleReplicaCleanup(proto.getContainerID(),
        DatanodeDetails.getFromProtoBuf(proto.getStaleDatanode()),
        proto.getStaleAssignmentEpoch(), proto.getSupersedingAssignmentEpoch(),
        fromProtoReason(proto.getReason()), proto.getCreatedTime(),
        proto.getUpdatedTime(), proto.getLastCommandTime(), proto.getMessage());
  }

  public static Codec<SCMDRStaleReplicaCleanup> getCodec() {
    return CODEC;
  }

  static SCMDRProtocol.SCMDRStaleReplicaCleanupProto.Reason toProtoReason(
      Reason reason) {
    if (reason == Reason.UNKNOWN) {
      return SCMDRProtocol.SCMDRStaleReplicaCleanupProto.Reason
          .REASON_UNKNOWN;
    }
    return SCMDRProtocol.SCMDRStaleReplicaCleanupProto.Reason.valueOf(
        reason.name());
  }

  static Reason fromProtoReason(
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto.Reason reason) {
    if (reason == SCMDRProtocol.SCMDRStaleReplicaCleanupProto.Reason
        .REASON_UNKNOWN) {
      return Reason.UNKNOWN;
    }
    return Reason.valueOf(reason.name());
  }

  public long getContainerID() {
    return containerID;
  }

  public DatanodeDetails getStaleDatanode() {
    return staleDatanode;
  }

  public long getStaleAssignmentEpoch() {
    return staleAssignmentEpoch;
  }

  public long getSupersedingAssignmentEpoch() {
    return supersedingAssignmentEpoch;
  }

  public Reason getReason() {
    return reason;
  }

  public String getMessage() {
    return message;
  }

  public long getCreatedTime() {
    return createdTime;
  }

  public long getUpdatedTime() {
    return updatedTime;
  }

  public long getLastCommandTime() {
    return lastCommandTime;
  }

  /**
   * The reason why a DR replica is stale.
   */
  public enum Reason {
    UNKNOWN,
    REASSIGNED_UNRESPONSIVE,
    REASSIGNED_RPO_BREACH,
    TARGET_CONTAINER_EXISTS,
    OLD_EPOCH_REPORT,
    STALE_REPLICA_REPORT,
    ABANDONED
  }
}
