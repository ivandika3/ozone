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

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.slf4j.Logger;

/**
 * Assignment-scoped cache for DR replication clients keyed by source DN UUID.
 */
final class DRGrpcReplicationClientCache {
  private static final long CLOSE_TIMEOUT_SECONDS = 6L;

  private final String name;
  private final ClientFactory factory;
  private final Logger log;
  private final Map<String, GrpcReplicationClient> clients =
      new HashMap<>();
  // Both clients and closed are guarded by the clients monitor.
  private boolean closed;

  DRGrpcReplicationClientCache(String name, ClientFactory factory, Logger log) {
    this.name = name;
    this.factory = factory;
    this.log = log;
  }

  GrpcReplicationClient get(DatanodeDetails source) throws IOException {
    String key = source.getUuidString();
    synchronized (clients) {
      if (closed) {
        throw new IOException("DR " + name + " client cache is closed");
      }
      GrpcReplicationClient client = clients.get(key);
      if (client == null) {
        client = factory.create(source);
        clients.put(key, client);
        log.debug("Created DR {} client for source {}", name, key);
      } else {
        log.debug("Reusing DR {} client for source {}", name, key);
      }
      return client;
    }
  }

  void closeAll() {
    List<Map.Entry<String, GrpcReplicationClient>> closeable;
    synchronized (clients) {
      if (closed) {
        return;
      }
      closed = true;
      closeable = new ArrayList<>(clients.entrySet());
      clients.clear();
    }
    for (Map.Entry<String, GrpcReplicationClient> entry : closeable) {
      forceClose(entry.getKey(), entry.getValue());
    }
    long deadline = System.nanoTime() +
        TimeUnit.SECONDS.toNanos(CLOSE_TIMEOUT_SECONDS);
    for (Map.Entry<String, GrpcReplicationClient> entry : closeable) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0L) {
        log.warn("Timed out closing DR {} clients", name);
        return;
      }
      if (!awaitClose(entry.getKey(), entry.getValue(), remaining)) {
        return;
      }
    }
  }

  private void forceClose(String source, GrpcReplicationClient client) {
    try {
      client.forceClose();
      log.debug("Signalled close for DR {} client from source {}", name, source);
    } catch (Exception e) {
      log.warn("Failed to signal close for DR {} client from source {}",
          name, source, e);
    }
  }

  private boolean awaitClose(String source, GrpcReplicationClient client,
      long timeoutNanos) {
    try {
      if (!client.awaitTermination(timeoutNanos, TimeUnit.NANOSECONDS)) {
        log.warn("DR {} client from source {} did not terminate promptly",
            name, source);
      }
      return true;
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      log.warn("Interrupted while closing DR {} client from source {}",
          name, source, ex);
      return false;
    } catch (Exception ex) {
      log.warn("Failed to await close for DR {} client from source {}",
          name, source, ex);
      return true;
    }
  }

  interface ClientFactory {
    GrpcReplicationClient create(DatanodeDetails source) throws IOException;
  }
}
