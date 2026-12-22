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

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeDetails.Port.Name;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaRequestProto;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos.DRContainerDeltaResponseProto;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pulls DR delta batches over the existing datanode replication gRPC channel.
 *
 * <p>This class fails over only the delta batch source. The selected source
 * determines which committed BCSID batch the target sees next; chunk payload
 * fetches may later fail over independently while applying that batch.
 */
public class ContainerDRGrpcDeltaPuller implements ContainerDRDeltaPuller {
  public static final Logger LOG =
      LoggerFactory.getLogger(ContainerDRGrpcDeltaPuller.class);

  private final SecurityConfig securityConfig;
  private final CertificateClient certClient;
  private final ContainerDRReplicationConfig drConfig;
  private final Map<Long, AssignmentSelector> selectors =
      new ConcurrentHashMap<>();
  private final DRGrpcReplicationClientCache clients;

  public ContainerDRGrpcDeltaPuller(ConfigurationSource conf,
      CertificateClient certClient, ContainerDRReplicationConfig drConfig) {
    this.securityConfig = new SecurityConfig(conf);
    this.certClient = certClient;
    this.drConfig = drConfig;
    this.clients = new DRGrpcReplicationClientCache("delta",
        this::createReplicationClient, LOG);
  }

  @Override
  public DRContainerDeltaResponseProto pull(
      DRStartTargetContainerReplicationCommand command, long fromBlockCommitSequenceId)
      throws IOException {
    DRContainerDeltaRequestProto request = createRequest(command, fromBlockCommitSequenceId);
    ContainerDRSourceSelector selector = selector(command);
    IOException lastFailure = null;
    DRContainerDeltaResponseProto strongestControlResponse = null;
    DRContainerDeltaResponseProto staleQuasiClosedResponse = null;
    // Delta failover is scoped to the block-commit stream. Once a source
    // returns a usable batch, ContainerDRTargetTask passes that source plus the
    // full assignment source list to the apply path for independent chunk
    // fetch failover.
    for (DatanodeDetails source : selector.candidates()) {
      LOG.debug("Pulling DR deltas for container {} from source {} at BCSID {}",
          command.getContainerID(), source.getUuidString(),
          fromBlockCommitSequenceId);
      try {
        GrpcReplicationClient client = clients.get(source);
        DRContainerDeltaResponseProto response =
            client.getDRContainerDeltaBatch(request,
                drConfig.getDeltaFetchTimeout().toMillis(),
                TimeUnit.MILLISECONDS);
        LOG.debug("Pulled DR delta batch for container {} from source {}",
            command.getContainerID(), source.getUuidString());
        if (isSourceRetryableStatus(response)) {
          selector.markFailed(source);
          strongestControlResponse = higherPriorityResponse(
              strongestControlResponse, response);
          continue;
        }
        if (isStaleQuasiClosedNoProgress(response,
            fromBlockCommitSequenceId)) {
          selector.markFailed(source);
          staleQuasiClosedResponse = higherSourceBcsIdResponse(
              staleQuasiClosedResponse, response);
          continue;
        }
        if (isUsableSourceResponse(response, fromBlockCommitSequenceId)) {
          selector.markSuccessful(source);
        }
        return response;
      } catch (IOException e) {
        lastFailure = e;
      } catch (RuntimeException e) {
        lastFailure = new IOException("Failed to pull DR deltas for " +
            "container " + command.getContainerID(), e);
      }
      selector.markFailed(source);
    }
    if (strongestControlResponse != null) {
      return strongestControlResponse;
    }
    if (staleQuasiClosedResponse != null) {
      return staleQuasiClosedResponse;
    }
    throw lastFailure == null ? new IOException("No DR source datanodes for " +
        "container " + command.getContainerID()) : lastFailure;
  }

  @Override
  public DatanodeDetails getLastSuccessfulSource(
      DRStartTargetContainerReplicationCommand command) {
    // The apply path treats this as the preferred block source, not the only
    // block source. Other assignment sources remain eligible for block fetches.
    AssignmentSelector selector = selectors.get(command.getContainerID());
    if (selector == null ||
        selector.assignmentEpoch != command.getAssignmentEpoch() ||
        selector.sourceSelector.getLastSuccessfulSource() == null) {
      return command.getSource();
    }
    return selector.sourceSelector.getLastSuccessfulSource();
  }

  @Override
  public void release(DRStartTargetContainerReplicationCommand command) {
    AssignmentSelector current = selectors.get(command.getContainerID());
    if (current == null ||
        (current.assignmentEpoch == command.getAssignmentEpoch() &&
            selectors.remove(command.getContainerID(), current))) {
      // Cancellation may remove the selector while pull() is creating a
      // client. The task's final release must close that late client.
      clients.closeAll();
    }
  }

  private ContainerDRSourceSelector selector(
      DRStartTargetContainerReplicationCommand command) {
    long assignmentEpoch = command.getAssignmentEpoch();
    AssignmentSelector selector = selectors.compute(command.getContainerID(),
        (containerID, current) -> {
          if (current == null || assignmentEpoch > current.assignmentEpoch) {
            return new AssignmentSelector(assignmentEpoch,
                new ContainerDRSourceSelector(command.getSources()));
          }
          return current;
        });
    if (selector.assignmentEpoch != assignmentEpoch) {
      return new ContainerDRSourceSelector(command.getSources());
    }
    return selector.sourceSelector;
  }

  @VisibleForTesting
  int selectorCountForTesting() {
    return selectors.size();
  }

  private static final class AssignmentSelector {
    private final long assignmentEpoch;
    private final ContainerDRSourceSelector sourceSelector;

    private AssignmentSelector(long assignmentEpoch,
        ContainerDRSourceSelector sourceSelector) {
      this.assignmentEpoch = assignmentEpoch;
      this.sourceSelector = sourceSelector;
    }
  }

  private DRContainerDeltaRequestProto createRequest(
      DRStartTargetContainerReplicationCommand command, long fromBlockCommitSequenceId) {
    return DRContainerDeltaRequestProto
        .newBuilder()
        .setContainerID(command.getContainerID())
        .setFromBlockCommitSequenceId(fromBlockCommitSequenceId)
        .setMaxRecords(drConfig.getMaxBatchRecords())
        .setMaxBytes(drConfig.getMaxBatchBytes())
        .setMaxSerializedBytes(drConfig.getMaxBatchSerializedBytes())
        .setAssignmentEpoch(command.getAssignmentEpoch())
        .build();
  }

  protected GrpcReplicationClient createReplicationClient(DatanodeDetails source)
      throws IOException {
    return GrpcReplicationClient.createForDRReplication(source.getIpAddress(),
            source.getPort(Name.REPLICATION).getValue(), securityConfig, certClient);
  }

  private static boolean isSourceRetryableStatus(
      DRContainerDeltaResponseProto response) {
    if (response == null) {
      return false;
    }
    DRContainerDeltaResponseProto.Status status = status(response);
    return status == DRContainerDeltaResponseProto.Status
        .DR_DELTA_CONTAINER_NOT_FOUND ||
        status == DRContainerDeltaResponseProto.Status
            .DR_DELTA_TABLE_UNAVAILABLE ||
        status == DRContainerDeltaResponseProto.Status.DR_DELTA_GAP;
  }

  private static boolean isUsableSourceResponse(
      DRContainerDeltaResponseProto response, long watermark) {
    if (response == null) {
      return false;
    }
    DRContainerDeltaResponseProto.Status status = status(response);
    if (status == DRContainerDeltaResponseProto.Status.DR_DELTA_CLEANED_UP) {
      return sourceBcsId(response, -1L) <= watermark;
    }
    if (status == DRContainerDeltaResponseProto.Status.DR_DELTA_NO_NEW_DELTAS) {
      return sourceBcsId(response, -1L) >= watermark;
    }
    return status == DRContainerDeltaResponseProto.Status.DR_DELTA_OK ||
        response.getDeltaCount() > 0 ||
        status == DRContainerDeltaResponseProto.Status.DR_DELTA_UNKNOWN;
  }

  /**
   * Identifies a quasi-closed source that cannot advance the requested
   * watermark and should be deprioritized for this pull attempt.
   *
   * <p>A QUASI_CLOSED replica can be a valid source when it still returns
   * deltas above the target watermark. However, a no-new-deltas response at or
   * below the requested watermark can be stale relative to another assignment
   * source that has already closed or reached a higher BCSID. In that case the
   * puller should try the next source before returning this response, so the
   * target does not understate RPO by tailing a stale quasi-closed replica.
   */
  private static boolean isStaleQuasiClosedNoProgress(
      DRContainerDeltaResponseProto response, long watermark) {
    if (response == null) {
      return false;
    }
    return status(response) == DRContainerDeltaResponseProto.Status
        .DR_DELTA_NO_NEW_DELTAS &&
        response.hasSourceContainerState() &&
        response.getSourceContainerState() ==
            org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos
                .ContainerDataProto.State.QUASI_CLOSED &&
        sourceBcsId(response, -1L) <= watermark;
  }

  private static long sourceBcsId(DRContainerDeltaResponseProto response,
      long defaultValue) {
    return response.hasSourceBlockCommitSequenceId() ?
        response.getSourceBlockCommitSequenceId() : defaultValue;
  }

  private static DRContainerDeltaResponseProto higherSourceBcsIdResponse(
      DRContainerDeltaResponseProto current,
      DRContainerDeltaResponseProto candidate) {
    if (current == null) {
      return candidate;
    }
    return sourceBcsId(candidate, -1L) > sourceBcsId(current, -1L) ?
        candidate : current;
  }

  private static DRContainerDeltaResponseProto higherPriorityResponse(
      DRContainerDeltaResponseProto current,
      DRContainerDeltaResponseProto candidate) {
    if (current == null) {
      return candidate;
    }
    return priority(status(candidate)) > priority(status(current)) ?
        candidate : current;
  }

  private static int priority(DRContainerDeltaResponseProto.Status status) {
    switch (status) {
    case DR_DELTA_GAP:
      return 3;
    case DR_DELTA_TABLE_UNAVAILABLE:
      return 2;
    case DR_DELTA_CONTAINER_NOT_FOUND:
      return 1;
    case DR_DELTA_OK:
    case DR_DELTA_NO_NEW_DELTAS:
    case DR_DELTA_CLEANED_UP:
    case DR_DELTA_UNKNOWN:
    default:
      return 0;
    }
  }

  private static DRContainerDeltaResponseProto.Status status(
      DRContainerDeltaResponseProto response) {
    if (response.hasStatus()) {
      return response.getStatus();
    }
    return DRContainerDeltaResponseProto.Status.DR_DELTA_UNKNOWN;
  }
}
