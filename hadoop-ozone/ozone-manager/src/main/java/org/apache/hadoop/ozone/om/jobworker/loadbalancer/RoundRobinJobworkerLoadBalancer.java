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

package org.apache.hadoop.ozone.om.jobworker.loadbalancer;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerInfo;

/**
 * The jobworker load balancer that uses round-robin algorithm.
 * TODO: Currently, the JWs are static and changing JWs need to create a new load balancer instance.
 *  This can cause the first few jobworkers to always be chosen since JobworkerNodeManager map should
 *  have a similar ordering. Possible ways to handle this
 *  1. We can shuffle the JWs list during construction to prevent the same first few JWs chosen
 *  2  We can use the last JW UUID instead of index and implement a refresh logic to refresh
 *     the jobworkers (to new / stale JWs) while not losing the previous JW state. However,
 *     we might need to handle edge cases like the last tracked JW doesn't exist (e.g. because
 *     it's stale).
 */
public class RoundRobinJobworkerLoadBalancer implements JobworkerLoadBalancer {

  private final List<JobworkerInfo> availableJobworkers;
  private final AtomicInteger roundRobinIndex = new AtomicInteger(0);

  public RoundRobinJobworkerLoadBalancer(List<JobworkerInfo> availableJobworkers) {
    this.availableJobworkers = availableJobworkers;
  }

  @Override
  public Optional<UUID> select() {
    if (availableJobworkers == null || availableJobworkers.isEmpty()) {
      return Optional.empty();
    }
    int nextIndex = Math.abs(roundRobinIndex.getAndIncrement() % availableJobworkers.size());
    return Optional.of(availableJobworkers.get(nextIndex).getUuid());
  }
}
