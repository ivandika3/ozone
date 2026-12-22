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

package org.apache.hadoop.hdds.scm;

import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_NETWORK_TOPOLOGY_AWARE_READ_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.client.StandaloneReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationFactor;
import org.apache.hadoop.hdds.scm.pipeline.MockPipeline;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests client-cache refresh when DR read locations change.
 */
class TestXceiverClientManagerDRReplicas {

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void acquireAddsDrReplica(boolean topologyAware) throws IOException {
    assertAcquireUpdatesDrReplicas(Collections.emptyList(),
        Collections.singletonList(MockDatanodeDetails.randomDatanodeDetails()), topologyAware);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void acquireChangesDrReplica(boolean topologyAware) throws IOException {
    assertAcquireUpdatesDrReplicas(Collections.singletonList(MockDatanodeDetails.randomDatanodeDetails()),
        Collections.singletonList(MockDatanodeDetails.randomDatanodeDetails()), topologyAware);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void acquireRemovesDrReplica(boolean topologyAware) throws IOException {
    assertAcquireUpdatesDrReplicas(Collections.singletonList(MockDatanodeDetails.randomDatanodeDetails()),
        Collections.emptyList(), topologyAware);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void concurrentReadsKeepSeparateDrReplicaClients(boolean topologyAware) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_NETWORK_TOPOLOGY_AWARE_READ_KEY, topologyAware);
    Pipeline first = MockPipeline.createPipeline(3).toBuilder()
        .setDRNodes(Collections.singletonList(MockDatanodeDetails.randomDatanodeDetails()))
        .build();
    Pipeline second = first.toBuilder()
        .setDRNodes(Collections.singletonList(MockDatanodeDetails.randomDatanodeDetails()))
        .build();

    try (XceiverClientManager manager = new XceiverClientManager(conf)) {
      XceiverClientSpi firstClient = manager.acquireClientForReadData(first);
      XceiverClientSpi secondClient = manager.acquireClientForReadData(second);
      ExecutorService executor = Executors.newFixedThreadPool(2);
      CountDownLatch start = new CountDownLatch(1);
      List<Future<?>> futures = new ArrayList<>();
      try {
        for (Pipeline pipeline : new Pipeline[] {first, second}) {
          XceiverClientSpi expectedClient = pipeline == first ? firstClient : secondClient;
          futures.add(executor.submit(() -> {
            start.await();
            for (int i = 0; i < 50; i++) {
              XceiverClientSpi client = manager.acquireClientForReadData(pipeline);
              try {
                assertSame(expectedClient, client);
                assertEquals(pipeline.getDRNodes(), client.getPipeline().getDRNodes());
              } finally {
                manager.releaseClientForReadData(client, false);
              }
            }
            return null;
          }));
        }
        start.countDown();
        for (Future<?> future : futures) {
          future.get(30, TimeUnit.SECONDS);
        }
        assertEquals(2, manager.getClientCache().asMap().size());
        assertEquals(1, firstClient.getRefcount());
        assertEquals(1, secondClient.getRefcount());
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        manager.releaseClientForReadData(firstClient, true);
        manager.releaseClientForReadData(secondClient, true);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void readFallsBackToAddedDrReplicaWhenSourcesAreUnavailable(boolean topologyAware) throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_NETWORK_TOPOLOGY_AWARE_READ_KEY, topologyAware);
    Pipeline original = MockPipeline.createPipeline(3);
    DatanodeDetails drNode = MockDatanodeDetails.randomDatanodeDetails();
    // STALE source replicas are still members of the read pipeline.
    Pipeline refreshed = original.toBuilder().setDRNodes(Collections.singletonList(drNode)).build();
    ContainerProtos.ContainerCommandRequestProto request = ContainerProtos.ContainerCommandRequestProto.newBuilder()
        .setCmdType(ContainerProtos.Type.GetBlock)
        .setContainerID(1)
        .setDatanodeUuid(original.getFirstNode().getUuidString())
        .setGetBlock(ContainerProtos.GetBlockRequestProto.newBuilder()
            .setBlockID(ContainerProtos.DatanodeBlockID.newBuilder().setContainerID(1).setLocalID(1)))
        .build();
    ContainerProtos.ContainerCommandResponseProto response = ContainerProtos.ContainerCommandResponseProto.newBuilder()
        .setCmdType(ContainerProtos.Type.GetBlock)
        .setResult(ContainerProtos.Result.SUCCESS)
        .build();

    try (XceiverClientManager manager = new XceiverClientManager(conf)) {
      XceiverClientSpi oldClient = manager.acquireClientForReadData(original);
      manager.releaseClientForReadData(oldClient, false);
      XceiverClientSpi client = manager.acquireClientForReadData(refreshed);
      try {
        XceiverClientGrpc grpcClient = spy((XceiverClientGrpc)client);
        List<DatanodeDetails> attemptedNodes = new ArrayList<>();
        doAnswer(invocation -> {
          DatanodeDetails dn = invocation.getArgument(1);
          attemptedNodes.add(dn);
          CompletableFuture<ContainerProtos.ContainerCommandResponseProto> future = new CompletableFuture<>();
          if (dn.equals(drNode)) {
            future.complete(response);
          } else {
            future.completeExceptionally(Status.UNAVAILABLE.withDescription("io exception").asRuntimeException());
          }
          return new XceiverClientReply(future);
        }).when(grpcClient).sendCommandAsync(any(ContainerProtos.ContainerCommandRequestProto.class),
            any(DatanodeDetails.class));

        assertSame(response, grpcClient.sendCommand(request, Collections.emptyList()));
        assertEquals(original.getNodes().size() + 1, attemptedNodes.size());
        assertEquals(drNode, attemptedNodes.get(attemptedNodes.size() - 1));
      } finally {
        manager.releaseClientForReadData(client, true);
      }
    }
  }

  private void assertAcquireUpdatesDrReplicas(List<DatanodeDetails> oldDrNodes,
      List<DatanodeDetails> newDrNodes, boolean topologyAware) throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(OZONE_NETWORK_TOPOLOGY_AWARE_READ_KEY, topologyAware);
    Pipeline original = MockPipeline.createPipeline(3).toBuilder()
        .setReplicationConfig(StandaloneReplicationConfig.getInstance(ReplicationFactor.THREE))
        .setDRNodes(oldDrNodes)
        .build();
    Pipeline refreshed = original.toBuilder().setDRNodes(newDrNodes).build();

    try (XceiverClientManager manager = new XceiverClientManager(conf)) {
      XceiverClientSpi oldClient = manager.acquireClientForReadData(original);
      XceiverClientSpi newClient = manager.acquireClientForReadData(refreshed);
      try {
        assertNotSame(oldClient, newClient);
        assertEquals(newDrNodes, newClient.getPipeline().getDRNodes());
        assertEquals(oldDrNodes, oldClient.getPipeline().getDRNodes());
        XceiverClientSpi reusedClient = manager.acquireClientForReadData(refreshed);
        try {
          assertSame(newClient, reusedClient);
        } finally {
          manager.releaseClientForReadData(reusedClient, false);
        }
        XceiverClientSpi reusedOldClient = manager.acquireClientForReadData(original);
        try {
          assertSame(oldClient, reusedOldClient);
        } finally {
          manager.releaseClientForReadData(reusedOldClient, false);
        }

        // Read clients are cached without the topology aware cache key.
        manager.releaseClient(oldClient, true, false);
        oldClient = null;
        assertEquals(1, manager.getClientCache().asMap().size());
      } finally {
        if (oldClient != null) {
          manager.releaseClientForReadData(oldClient, false);
        }
        manager.releaseClient(newClient, true, false);
      }
      assertEquals(0, manager.getClientCache().asMap().size());
    }
  }
}
