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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.event.Level;

/**
 * Tests target-pull DR delta requests over the replication gRPC client.
 */
class TestContainerDRGrpcDeltaPuller {

  @BeforeAll
  public static void beforeAll() {
    GenericTestUtils.setLogLevel(ContainerDRGrpcDeltaPuller.LOG, Level.DEBUG);
  }

  @AfterAll
  public static void afterAll() {
    GenericTestUtils.setLogLevel(ContainerDRGrpcDeltaPuller.LOG, Level.INFO);
  }

  @Test
  void pullsDeltasFromSourceStartingAtTargetWatermark() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    ArgumentCaptor<ContainerProtos.DRContainerDeltaRequestProto> captor =
        ArgumentCaptor.forClass(
            ContainerProtos.DRContainerDeltaRequestProto.class);
    ContainerProtos.DRContainerDeltaResponseProto first = response(1L, 11L);
    when(client.getDRContainerDeltaBatch(captor.capture(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(first);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(), client);
    DRStartTargetContainerReplicationCommand command =
        command(1L, 3L, source);
    ContainerProtos.DRContainerDeltaResponseProto result =
        subject.pull(command, 10L);

    assertThat(result).isEqualTo(first);
    assertThat(subject.sources).containsExactly(source);
    ContainerProtos.DRContainerDeltaRequestProto request = captor.getValue();
    assertThat(request.getContainerID()).isEqualTo(1L);
    assertThat(request.getFromBlockCommitSequenceId()).isEqualTo(10L);
    assertThat(request.getAssignmentEpoch()).isEqualTo(3L);
    assertThat(request.getMaxRecords()).isEqualTo(1000);
    assertThat(request.getMaxBytes()).isEqualTo(128L * 1024 * 1024);
    assertThat(request.getMaxSerializedBytes()).isEqualTo(16L * 1024 * 1024);
    verify(client, never()).forceClose();
    subject.release(command);
    verify(client).forceClose();
  }

  @Test
  void reusesClientForRepeatedPullsFromSameSource() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(client.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(), client);
    DRStartTargetContainerReplicationCommand command =
        command(1L, 3L, source);

    subject.pull(command, 10L);
    subject.pull(command, 12L);

    assertThat(subject.sources).containsExactly(source);
    verify(client, times(2)).getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class));
    verify(client, never()).forceClose();
    subject.release(command);
    verify(client).forceClose();
  }

  @Test
  void failsOverToNextSourceWhenCurrentSourceFails() throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenThrow(new IOException("source failed"));
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient);
    ContainerProtos.DRContainerDeltaResponseProto result =
        subject.pull(command(1L, 3L, source1, source2), 10L);

    assertThat(result).isEqualTo(response);
    assertThat(subject.getLastSuccessfulSource(
        command(1L, 3L, source1, source2))).isEqualTo(source2);
    assertThat(subject.sources).containsExactly(source1, source2);
    verify(firstClient, never()).forceClose();
    verify(secondClient, never()).forceClose();
    subject.release(command(1L, 3L, source1, source2));
    verify(firstClient).forceClose();
    verify(secondClient).forceClose();
  }

  @Test
  void nextPullStartsFromLastSuccessfulSource() throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenThrow(new IOException("source failed"));
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);
    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient);
    DRStartTargetContainerReplicationCommand command =
        command(1L, 3L, source1, source2);

    subject.pull(command, 10L);
    subject.pull(command, 12L);

    assertThat(subject.sources).containsExactly(source1, source2);
    verify(secondClient, times(2)).getDRContainerDeltaBatch(anyRequest(),
        anyLong(), any(TimeUnit.class));
    assertThat(subject.getLastSuccessfulSource(command)).isEqualTo(source2);
  }

  @Test
  void newerAssignmentEpochRemovesOlderSelectorState() throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenThrow(new IOException("source failed"));
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);
    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient);
    DRStartTargetContainerReplicationCommand oldAssignment =
        command(1L, 3L, source1, source2);
    DRStartTargetContainerReplicationCommand newAssignment =
        command(1L, 4L, source1, source2);

    subject.pull(oldAssignment, 10L);
    subject.pull(newAssignment, 12L);

    assertThat(subject.selectorCountForTesting()).isEqualTo(1);
    subject.release(oldAssignment);
    assertThat(subject.selectorCountForTesting()).isEqualTo(1);
    verify(firstClient, never()).forceClose();
    verify(secondClient, never()).forceClose();
    subject.release(newAssignment);
    assertThat(subject.selectorCountForTesting()).isEqualTo(0);
    verify(firstClient).forceClose();
    verify(secondClient).forceClose();
    assertThat(subject.getLastSuccessfulSource(oldAssignment))
        .isEqualTo(source1);
    assertThat(subject.getLastSuccessfulSource(newAssignment))
        .isEqualTo(source1);
  }

  @Test
  void staleLowerAssignmentEpochDoesNotMutateNewerSelectorState()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient thirdClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenThrow(new IOException("stale source failed"));
    when(thirdClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient, thirdClient);
    DRStartTargetContainerReplicationCommand oldAssignment =
        command(1L, 3L, source1, source2);
    DRStartTargetContainerReplicationCommand newAssignment =
        command(1L, 4L, source1, source2);

    subject.pull(newAssignment, 10L);
    subject.pull(oldAssignment, 10L);

    assertThat(subject.selectorCountForTesting()).isEqualTo(1);
    assertThat(subject.getLastSuccessfulSource(newAssignment))
        .isEqualTo(source1);
  }

  @Test
  void failsOverToNextSourceWhenCurrentSourceReportsUnavailable()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto unavailable =
        statusResponse(1L, ContainerProtos.DRContainerDeltaResponseProto
            .Status.DR_DELTA_TABLE_UNAVAILABLE);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(unavailable);
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(response);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient);
    ContainerProtos.DRContainerDeltaResponseProto result =
        subject.pull(command(1L, 3L, source1, source2), 10L);

    assertThat(result).isEqualTo(response);
    assertThat(subject.sources).containsExactly(source1, source2);
    verify(firstClient, never()).forceClose();
    verify(secondClient, never()).forceClose();
    subject.release(command(1L, 3L, source1, source2));
    verify(firstClient).forceClose();
    verify(secondClient).forceClose();
  }

  @Test
  void retryableControlResponsesDoNotUpdateLastSuccessfulSource()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto unavailable =
        statusResponse(1L, ContainerProtos.DRContainerDeltaResponseProto
            .Status.DR_DELTA_TABLE_UNAVAILABLE);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(unavailable);
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(unavailable);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient);
    DRStartTargetContainerReplicationCommand command =
        command(1L, 3L, source1, source2);
    ContainerProtos.DRContainerDeltaResponseProto result =
        subject.pull(command, 10L);

    assertThat(result).isEqualTo(unavailable);
    assertThat(subject.getLastSuccessfulSource(command)).isEqualTo(source1);
    assertThat(subject.sources).containsExactly(source1, source2);
    verify(firstClient, never()).forceClose();
    verify(secondClient, never()).forceClose();
    subject.release(command);
    verify(firstClient).forceClose();
    verify(secondClient).forceClose();
  }

  @Test
  void triesNextSourceWhenQuasiClosedSourceHasNoProgress()
      throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto staleQuasiClosed =
        response(1L, 80L,
            ContainerProtos.ContainerDataProto.State.QUASI_CLOSED);
    ContainerProtos.DRContainerDeltaResponseProto higherSource =
        response(1L, 100L);
    when(firstClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(staleQuasiClosed);
    when(secondClient.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class)))
        .thenReturn(higherSource);

    TestingPuller subject = new TestingPuller(new OzoneConfiguration(),
        firstClient, secondClient);
    ContainerProtos.DRContainerDeltaResponseProto result =
        subject.pull(command(1L, 3L, source1, source2), 80L);

    assertThat(result).isEqualTo(higherSource);
    assertThat(subject.sources).containsExactly(source1, source2);
    subject.release(command(1L, 3L, source1, source2));
    verify(firstClient).forceClose();
    verify(secondClient).forceClose();
  }

  @Test
  void appliesConfiguredTimeoutToEachDeltaFetch()
      throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    ContainerProtos.DRContainerDeltaResponseProto response =
        response(1L, 12L);
    when(client.getDRContainerDeltaBatch(anyRequest(), anyLong(),
        any(TimeUnit.class))).thenReturn(response);
    OzoneConfiguration conf = new OzoneConfiguration();
    ContainerDRReplicationConfig config =
        conf.getObject(ContainerDRReplicationConfig.class);
    config.setDeltaFetchTimeout(Duration.ofMillis(17));
    conf.setFromObject(config);

    TestingPuller subject = new TestingPuller(conf, client);

    subject.pull(command(1L, 3L, source), 10L);

    verify(client).getDRContainerDeltaBatch(anyRequest(),
        org.mockito.ArgumentMatchers.eq(17L),
        org.mockito.ArgumentMatchers.eq(TimeUnit.MILLISECONDS));
  }

  private static DRStartTargetContainerReplicationCommand command(long containerID,
      long epoch, DatanodeDetails... sources) {
    DatanodeDetails target = MockDatanodeDetails.randomDatanodeDetails();
    return new DRStartTargetContainerReplicationCommand(containerID,
        Arrays.asList(sources), target, epoch);
  }

  private static ContainerProtos.DRContainerDeltaResponseProto response(
      long containerID, long sourceBCSID) {
    return response(containerID, sourceBCSID,
        ContainerProtos.ContainerDataProto.State.OPEN);
  }

  private static ContainerProtos.DRContainerDeltaResponseProto response(
      long containerID, long sourceBCSID,
      ContainerProtos.ContainerDataProto.State state) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(ContainerProtos.DRContainerDeltaResponseProto.Status
            .DR_DELTA_NO_NEW_DELTAS)
        .setSourceContainerState(state)
        .setSourceBlockCommitSequenceId(sourceBCSID)
        .build();
  }

  private static ContainerProtos.DRContainerDeltaResponseProto statusResponse(
      long containerID,
      ContainerProtos.DRContainerDeltaResponseProto.Status status) {
    return ContainerProtos.DRContainerDeltaResponseProto.newBuilder()
        .setContainerID(containerID)
        .setStatus(status)
        .build();
  }

  private static ContainerProtos.DRContainerDeltaRequestProto anyRequest() {
    return org.mockito.ArgumentMatchers.any(
        ContainerProtos.DRContainerDeltaRequestProto.class);
  }

  private static final class TestingPuller extends ContainerDRGrpcDeltaPuller {
    private final List<GrpcReplicationClient> clients;
    private final List<DatanodeDetails> sources = new ArrayList<>();

    private TestingPuller(OzoneConfiguration conf,
        GrpcReplicationClient... clients) {
      super(conf, null, conf.getObject(ContainerDRReplicationConfig.class));
      this.clients = new ArrayList<>(Arrays.asList(clients));
    }

    @Override
    protected GrpcReplicationClient createReplicationClient(
        DatanodeDetails source) throws IOException {
      sources.add(source);
      return clients.remove(0);
    }
  }
}
