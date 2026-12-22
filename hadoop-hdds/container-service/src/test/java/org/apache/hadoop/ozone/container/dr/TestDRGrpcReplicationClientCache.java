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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.MockDatanodeDetails;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Tests assignment-scoped DR gRPC replication client caching.
 */
class TestDRGrpcReplicationClientCache {

  @Test
  void reusesClientForSameSource() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    TestingFactory factory = new TestingFactory(client);
    DRGrpcReplicationClientCache subject = new DRGrpcReplicationClientCache(
        "test", factory, LoggerFactory.getLogger(getClass()));

    GrpcReplicationClient first = subject.get(source);
    GrpcReplicationClient second = subject.get(source);

    assertThat(first).isSameAs(client);
    assertThat(second).isSameAs(client);
    assertThat(factory.sources).containsExactly(source);
  }

  @Test
  void closesAllCachedClientsAndIgnoresCloseFailure() throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    doThrow(new IllegalStateException("close failed"))
        .when(firstClient).forceClose();
    TestingFactory factory = new TestingFactory(firstClient, secondClient);
    DRGrpcReplicationClientCache subject = new DRGrpcReplicationClientCache(
        "test", factory, LoggerFactory.getLogger(getClass()));

    subject.get(source1);
    subject.get(source2);
    subject.closeAll();

    verify(firstClient).forceClose();
    verify(secondClient).forceClose();
  }

  @Test
  void signalsEveryClientShutdownOnCallingThread() throws Exception {
    DatanodeDetails source1 = MockDatanodeDetails.randomDatanodeDetails();
    DatanodeDetails source2 = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient firstClient = mock(GrpcReplicationClient.class);
    GrpcReplicationClient secondClient = mock(GrpcReplicationClient.class);
    List<Thread> closingThreads =
        Collections.synchronizedList(new ArrayList<>());
    doAnswer(invocation -> {
      closingThreads.add(Thread.currentThread());
      return null;
    }).when(firstClient).forceClose();
    doAnswer(invocation -> {
      closingThreads.add(Thread.currentThread());
      return null;
    }).when(secondClient).forceClose();
    DRGrpcReplicationClientCache subject = new DRGrpcReplicationClientCache(
        "test", new TestingFactory(firstClient, secondClient),
        LoggerFactory.getLogger(getClass()));
    subject.get(source1);
    subject.get(source2);
    Thread callingThread = Thread.currentThread();

    subject.closeAll();

    assertThat(closingThreads).containsExactly(callingThread, callingThread);
  }

  @Test
  void rejectsClientCreationAfterClose() throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    DRGrpcReplicationClientCache subject = new DRGrpcReplicationClientCache(
        "test", new TestingFactory(client),
        LoggerFactory.getLogger(getClass()));

    subject.closeAll();

    assertThatThrownBy(() -> subject.get(source))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("cache is closed");
  }

  @Test
  void closeWaitsForConcurrentCreationAndClosesCreatedClient()
      throws Exception {
    DatanodeDetails source = MockDatanodeDetails.randomDatanodeDetails();
    GrpcReplicationClient client = mock(GrpcReplicationClient.class);
    CountDownLatch factoryEntered = new CountDownLatch(1);
    CountDownLatch allowFactory = new CountDownLatch(1);
    DRGrpcReplicationClientCache subject = new DRGrpcReplicationClientCache(
        "test", ignored -> {
          factoryEntered.countDown();
          try {
            allowFactory.await();
          } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException(ex);
          }
          return client;
        }, LoggerFactory.getLogger(getClass()));
    CompletableFuture<GrpcReplicationClient> acquisition =
        CompletableFuture.supplyAsync(() -> {
          try {
            return subject.get(source);
          } catch (IOException ex) {
            throw new IllegalStateException(ex);
          }
        });
    assertThat(factoryEntered.await(1L, TimeUnit.SECONDS)).isTrue();
    CompletableFuture<Void> close =
        CompletableFuture.runAsync(subject::closeAll);

    assertThat(close).isNotDone();
    allowFactory.countDown();

    assertThat(acquisition.get(1L, TimeUnit.SECONDS)).isSameAs(client);
    close.get(1L, TimeUnit.SECONDS);
    verify(client).forceClose();
    assertThatThrownBy(() -> subject.get(source))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("cache is closed");
  }

  private static final class TestingFactory
      implements DRGrpcReplicationClientCache.ClientFactory {
    private final List<GrpcReplicationClient> clients;
    private final List<DatanodeDetails> sources = new ArrayList<>();

    private TestingFactory(GrpcReplicationClient... clients) {
      this.clients = new ArrayList<>(Arrays.asList(clients));
    }

    @Override
    public GrpcReplicationClient create(DatanodeDetails source)
        throws IOException {
      sources.add(source);
      return clients.remove(0);
    }
  }
}
