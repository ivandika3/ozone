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

package org.apache.hadoop.hdds.scm.ha.invoker;

import java.io.IOException;
import java.util.Collection;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol.SCMDRReplicationAssignmentProto;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol.SCMDRStaleReplicaCleanupProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRProgressCheckpoint;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRProgressState;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManager;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRStaleReplicaCleanup;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRStateManager;
import org.apache.hadoop.hdds.scm.ha.SCMRatisResponse;
import org.apache.hadoop.hdds.scm.ha.SCMRatisServer;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.ratis.protocol.Message;

/** Code generated for {@link SCMDRStateManager}.  Do not modify. */
public class SCMDRStateManagerInvoker extends ScmInvoker<SCMDRStateManager> {
  enum ReplicateMethod implements NameAndParameterTypes {
    abandonAssignment(new Class<?>[][] {
        null,
        null,
        null,
        new Class<?>[] {HddsProtos.ContainerID.class, Long.class, SCMDRProtocol.SCMDRStaleReplicaCleanupProto.class}
    }),
    deleteStaleReplicaCleanup(new Class<?>[][] {
        null,
        new Class<?>[] {String.class}
    }),
    deleteState(new Class<?>[][] {
        null,
        null,
        new Class<?>[] {HddsProtos.ContainerID.class, Long.class}
    }),
    putAssignmentIfAbsent(new Class<?>[][] {
        null,
        new Class<?>[] {SCMDRProtocol.SCMDRReplicationAssignmentProto.class}
    }),
    putProgressCheckpoint(new Class<?>[][] {
        null,
        new Class<?>[] {SCMDRProtocol.SCMDRProgressCheckpointProto.class}
    }),
    putStaleReplicaCleanup(new Class<?>[][] {
        null,
        new Class<?>[] {SCMDRProtocol.SCMDRStaleReplicaCleanupProto.class}
    }),
    reassignAssignment(new Class<?>[][] {
        null,
        null,
        null,
        null,
        new Class<?>[] {HddsProtos.ContainerID.class, Long.class, SCMDRProtocol.SCMDRReplicationAssignmentProto.class,
            SCMDRProtocol.SCMDRStaleReplicaCleanupProto.class}
    }),
    transitionAssignment(new Class<?>[][] {
        null,
        null,
        null,
        null,
        null,
        new Class<?>[] {HddsProtos.ContainerID.class, Long.class,
            SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.class, Long.class, Long.class}
    });

    private final Class<?>[][] parameterTypes;

    ReplicateMethod(Class<?>[][] parameterTypes) {
      this.parameterTypes = parameterTypes;
    }

    @Override
    public Class<?>[] getParameterTypes(int numArgs) {
      return parameterTypes[numArgs];
    }
  }

  public SCMDRStateManagerInvoker(SCMDRStateManager impl, SCMRatisServer ratis) {
    super(impl, SCMDRStateManagerInvoker::newProxy, ratis);
  }

  @Override
  public Class<SCMDRStateManager> getApi() {
    return SCMDRStateManager.class;
  }

  static SCMDRStateManager newProxy(ScmInvoker<SCMDRStateManager> invoker) {
    return new SCMDRStateManager() {

      @Override
      public SCMDRProtocol.SCMDRStaleReplicaCleanupProto abandonAssignment(HddsProtos.ContainerID arg0, Long arg1,
          SCMDRProtocol.SCMDRStaleReplicaCleanupProto arg2) throws IOException {
        final Object[] args = {arg0, arg1, arg2};
        return (SCMDRStaleReplicaCleanupProto)invoker.invokeReplicateDirect(ReplicateMethod.abandonAssignment, args);
      }

      @Override
      public void deleteStaleReplicaCleanup(String arg0) throws IOException {
        final Object[] args = {arg0};
        invoker.invokeReplicateDirect(ReplicateMethod.deleteStaleReplicaCleanup, args);
      }

      @Override
      public Boolean deleteState(HddsProtos.ContainerID arg0, Long arg1) throws IOException {
        final Object[] args = {arg0, arg1};
        return (Boolean)invoker.invokeReplicateDirect(ReplicateMethod.deleteState, args);
      }

      @Override
      public SCMDRReplicationAssignment getAssignment(ContainerID arg0) {
        return invoker.getImpl().getAssignment(arg0);
      }

      @Override
      public Collection<SCMDRReplicationAssignment> getAssignments() {
        return invoker.getImpl().getAssignments();
      }

      @Override
      public Collection<SCMDRReplicationAssignment> getAssignmentsAfter(ContainerID arg0, int arg1) {
        return invoker.getImpl().getAssignmentsAfter(arg0, arg1);
      }

      @Override
      public SCMDRReplicationManager.DRReplicaReport getDrReplicaReport(ContainerID arg0, DatanodeDetails arg1) {
        return invoker.getImpl().getDrReplicaReport(arg0, arg1);
      }

      @Override
      public Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports() {
        return invoker.getImpl().getDrReplicaReports();
      }

      @Override
      public Collection<SCMDRReplicationManager.DRReplicaReport> getDrReplicaReports(ContainerID arg0) {
        return invoker.getImpl().getDrReplicaReports(arg0);
      }

      @Override
      public SCMDRProgressState getProgress(ContainerID arg0) {
        return invoker.getImpl().getProgress(arg0);
      }

      @Override
      public SCMDRProgressCheckpoint getProgressCheckpoint(ContainerID arg0) {
        return invoker.getImpl().getProgressCheckpoint(arg0);
      }

      @Override
      public Collection<SCMDRProgressCheckpoint> getProgressCheckpoints() {
        return invoker.getImpl().getProgressCheckpoints();
      }

      @Override
      public Collection<SCMDRProgressState> getProgressStates() {
        return invoker.getImpl().getProgressStates();
      }

      @Override
      public SCMDRStaleReplicaCleanup getStaleReplicaCleanup(String arg0) {
        return invoker.getImpl().getStaleReplicaCleanup(arg0);
      }

      @Override
      public Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups() {
        return invoker.getImpl().getStaleReplicaCleanups();
      }

      @Override
      public Collection<SCMDRStaleReplicaCleanup> getStaleReplicaCleanups(ContainerID arg0) {
        return invoker.getImpl().getStaleReplicaCleanups(arg0);
      }

      @Override
      public SCMDRProtocol.SCMDRReplicationAssignmentProto
          putAssignmentIfAbsent(SCMDRProtocol.SCMDRReplicationAssignmentProto arg0) throws IOException {
        final Object[] args = {arg0};
        return (SCMDRReplicationAssignmentProto)invoker.invokeReplicateDirect(ReplicateMethod.putAssignmentIfAbsent,
            args);
      }

      @Override
      public void putDrReplicaReport(SCMDRReplicationManager.DRReplicaReport arg0) {
        invoker.getImpl().putDrReplicaReport(arg0);
      }

      @Override
      public SCMDRProgressState putProgress(SCMDRProgressState arg0) {
        return invoker.getImpl().putProgress(arg0);
      }

      @Override
      public void putProgressCheckpoint(SCMDRProtocol.SCMDRProgressCheckpointProto arg0) throws IOException {
        final Object[] args = {arg0};
        invoker.invokeReplicateDirect(ReplicateMethod.putProgressCheckpoint, args);
      }

      @Override
      public void putStaleReplicaCleanup(SCMDRProtocol.SCMDRStaleReplicaCleanupProto arg0) throws IOException {
        final Object[] args = {arg0};
        invoker.invokeReplicateDirect(ReplicateMethod.putStaleReplicaCleanup, args);
      }

      @Override
      public SCMDRProtocol.SCMDRReplicationAssignmentProto reassignAssignment(HddsProtos.ContainerID arg0, Long arg1,
          SCMDRProtocol.SCMDRReplicationAssignmentProto arg2, SCMDRProtocol.SCMDRStaleReplicaCleanupProto arg3) throws
          IOException {
        final Object[] args = {arg0, arg1, arg2, arg3};
        return (SCMDRReplicationAssignmentProto)invoker.invokeReplicateDirect(ReplicateMethod.reassignAssignment, args);
      }

      @Override
      public void reinitialize(Table arg0, Table arg1, Table arg2) throws IOException {
        invoker.getImpl().reinitialize(arg0, arg1, arg2);
      }

      @Override
      public void removeDrReplicaReport(ContainerID arg0, DatanodeDetails arg1) {
        invoker.getImpl().removeDrReplicaReport(arg0, arg1);
      }

      @Override
      public SCMDRProtocol.SCMDRReplicationAssignmentProto transitionAssignment(HddsProtos.ContainerID arg0, Long arg1,
          SCMDRProtocol.SCMDRReplicationAssignmentProto.Event arg2, Long arg3, Long arg4) throws IOException {
        final Object[] args = {arg0, arg1, arg2, arg3, arg4};
        return (SCMDRReplicationAssignmentProto)invoker.invokeReplicateDirect(ReplicateMethod.transitionAssignment,
            args);
      }
    };
  }

  @SuppressWarnings({"unchecked", "checkstyle:MethodLength"})
  @Override
  public Message invokeLocal(String methodName, Object[] p) throws Exception {
    final Class<?> returnType;
    final Object returnValue;
    switch (methodName) {
    case "abandonAssignment":
      final HddsProtos.ContainerID arg0 = p.length > 0 ? (HddsProtos.ContainerID) p[0] : null;
      final Long arg1 = p.length > 1 ? (Long) p[1] : null;
      final SCMDRProtocol.SCMDRStaleReplicaCleanupProto arg2 = p.length > 2 ?
          (SCMDRProtocol.SCMDRStaleReplicaCleanupProto) p[2] : null;
      returnType = SCMDRProtocol.SCMDRStaleReplicaCleanupProto.class;
      returnValue = getImpl().abandonAssignment(arg0, arg1, arg2);
      break;

    case "deleteStaleReplicaCleanup":
      final String arg3 = p.length > 0 ? (String) p[0] : null;
      getImpl().deleteStaleReplicaCleanup(arg3);
      return Message.EMPTY;

    case "deleteState":
      final HddsProtos.ContainerID arg4 = p.length > 0 ? (HddsProtos.ContainerID) p[0] : null;
      final Long arg5 = p.length > 1 ? (Long) p[1] : null;
      returnType = Boolean.class;
      returnValue = getImpl().deleteState(arg4, arg5);
      break;

    case "getAssignment":
      final ContainerID arg6 = p.length > 0 ? (ContainerID) p[0] : null;
      returnType = SCMDRReplicationAssignment.class;
      returnValue = getImpl().getAssignment(arg6);
      break;

    case "getAssignments":
      returnType = Collection.class;
      returnValue = getImpl().getAssignments();
      break;

    case "getAssignmentsAfter":
      final ContainerID arg7 = p.length > 0 ? (ContainerID) p[0] : null;
      final int arg8 = p.length > 1 ? (int) p[1] : 0;
      returnType = Collection.class;
      returnValue = getImpl().getAssignmentsAfter(arg7, arg8);
      break;

    case "getDrReplicaReport":
      final ContainerID arg9 = p.length > 0 ? (ContainerID) p[0] : null;
      final DatanodeDetails arg10 = p.length > 1 ? (DatanodeDetails) p[1] : null;
      returnType = SCMDRReplicationManager.DRReplicaReport.class;
      returnValue = getImpl().getDrReplicaReport(arg9, arg10);
      break;

    case "getDrReplicaReports":
      if (p.length == 0) {
        returnType = Collection.class;
        returnValue = getImpl().getDrReplicaReports();
        break;
      }
      if (p.length == 1 && (p[0] == null || ContainerID.class.isInstance(p[0]))) {
        final ContainerID arg11 = (ContainerID) p[0];
        returnType = Collection.class;
        returnValue = getImpl().getDrReplicaReports(arg11);
        break;
      }
      throw new IllegalArgumentException("Method not found: " + methodName + " in SCMDRStateManager");

    case "getProgress":
      final ContainerID arg12 = p.length > 0 ? (ContainerID) p[0] : null;
      returnType = SCMDRProgressState.class;
      returnValue = getImpl().getProgress(arg12);
      break;

    case "getProgressCheckpoint":
      final ContainerID arg13 = p.length > 0 ? (ContainerID) p[0] : null;
      returnType = SCMDRProgressCheckpoint.class;
      returnValue = getImpl().getProgressCheckpoint(arg13);
      break;

    case "getProgressCheckpoints":
      returnType = Collection.class;
      returnValue = getImpl().getProgressCheckpoints();
      break;

    case "getProgressStates":
      returnType = Collection.class;
      returnValue = getImpl().getProgressStates();
      break;

    case "getStaleReplicaCleanup":
      final String arg14 = p.length > 0 ? (String) p[0] : null;
      returnType = SCMDRStaleReplicaCleanup.class;
      returnValue = getImpl().getStaleReplicaCleanup(arg14);
      break;

    case "getStaleReplicaCleanups":
      if (p.length == 0) {
        returnType = Collection.class;
        returnValue = getImpl().getStaleReplicaCleanups();
        break;
      }
      if (p.length == 1 && (p[0] == null || ContainerID.class.isInstance(p[0]))) {
        final ContainerID arg15 = (ContainerID) p[0];
        returnType = Collection.class;
        returnValue = getImpl().getStaleReplicaCleanups(arg15);
        break;
      }
      throw new IllegalArgumentException("Method not found: " + methodName + " in SCMDRStateManager");

    case "putAssignmentIfAbsent":
      final SCMDRProtocol.SCMDRReplicationAssignmentProto arg16 = p.length > 0 ?
          (SCMDRProtocol.SCMDRReplicationAssignmentProto) p[0] : null;
      returnType = SCMDRProtocol.SCMDRReplicationAssignmentProto.class;
      returnValue = getImpl().putAssignmentIfAbsent(arg16);
      break;

    case "putDrReplicaReport":
      final SCMDRReplicationManager.DRReplicaReport arg17 = p.length > 0 ? (SCMDRReplicationManager.DRReplicaReport)
          p[0] : null;
      getImpl().putDrReplicaReport(arg17);
      return Message.EMPTY;

    case "putProgress":
      final SCMDRProgressState arg18 = p.length > 0 ? (SCMDRProgressState) p[0] : null;
      returnType = SCMDRProgressState.class;
      returnValue = getImpl().putProgress(arg18);
      break;

    case "putProgressCheckpoint":
      final SCMDRProtocol.SCMDRProgressCheckpointProto arg19 = p.length > 0 ?
          (SCMDRProtocol.SCMDRProgressCheckpointProto) p[0] : null;
      getImpl().putProgressCheckpoint(arg19);
      return Message.EMPTY;

    case "putStaleReplicaCleanup":
      final SCMDRProtocol.SCMDRStaleReplicaCleanupProto arg20 = p.length > 0 ?
          (SCMDRProtocol.SCMDRStaleReplicaCleanupProto) p[0] : null;
      getImpl().putStaleReplicaCleanup(arg20);
      return Message.EMPTY;

    case "reassignAssignment":
      final HddsProtos.ContainerID arg21 = p.length > 0 ? (HddsProtos.ContainerID) p[0] : null;
      final Long arg22 = p.length > 1 ? (Long) p[1] : null;
      final SCMDRProtocol.SCMDRReplicationAssignmentProto arg23 = p.length > 2 ?
          (SCMDRProtocol.SCMDRReplicationAssignmentProto) p[2] : null;
      final SCMDRProtocol.SCMDRStaleReplicaCleanupProto arg24 = p.length > 3 ?
          (SCMDRProtocol.SCMDRStaleReplicaCleanupProto) p[3] : null;
      returnType = SCMDRProtocol.SCMDRReplicationAssignmentProto.class;
      returnValue = getImpl().reassignAssignment(arg21, arg22, arg23, arg24);
      break;

    case "reinitialize":
      final Table arg25 = p.length > 0 ? (Table) p[0] : null;
      final Table arg26 = p.length > 1 ? (Table) p[1] : null;
      final Table arg27 = p.length > 2 ? (Table) p[2] : null;
      getImpl().reinitialize(arg25, arg26, arg27);
      return Message.EMPTY;

    case "removeDrReplicaReport":
      final ContainerID arg28 = p.length > 0 ? (ContainerID) p[0] : null;
      final DatanodeDetails arg29 = p.length > 1 ? (DatanodeDetails) p[1] : null;
      getImpl().removeDrReplicaReport(arg28, arg29);
      return Message.EMPTY;

    case "transitionAssignment":
      final HddsProtos.ContainerID arg30 = p.length > 0 ? (HddsProtos.ContainerID) p[0] : null;
      final Long arg31 = p.length > 1 ? (Long) p[1] : null;
      final SCMDRProtocol.SCMDRReplicationAssignmentProto.Event arg32 = p.length > 2 ?
          (SCMDRProtocol.SCMDRReplicationAssignmentProto.Event) p[2] : null;
      final Long arg33 = p.length > 3 ? (Long) p[3] : null;
      final Long arg34 = p.length > 4 ? (Long) p[4] : null;
      returnType = SCMDRProtocol.SCMDRReplicationAssignmentProto.class;
      returnValue = getImpl().transitionAssignment(arg30, arg31, arg32, arg33, arg34);
      break;

    default:
      throw new IllegalArgumentException("Method not found: " + methodName + " in SCMDRStateManager");
    }

    return SCMRatisResponse.encode(returnValue, returnType);
  }
}
