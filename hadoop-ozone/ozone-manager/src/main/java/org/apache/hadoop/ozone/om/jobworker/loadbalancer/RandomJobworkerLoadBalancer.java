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

import java.security.SecureRandom;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.hadoop.ozone.om.jobworker.node.JobworkerInfo;

/**
 * The jobworker load balancer that chooses the worker randomly.
 */
public class RandomJobworkerLoadBalancer implements JobworkerLoadBalancer {

  private final List<JobworkerInfo> availableJobworkers;
  private final SecureRandom secureRandom;

  public RandomJobworkerLoadBalancer(List<JobworkerInfo> availableJobworkers) {
    this.availableJobworkers = availableJobworkers;
    this.secureRandom = new SecureRandom();
  }

  @Override
  public Optional<UUID> select() {
    if (availableJobworkers == null || availableJobworkers.isEmpty()) {
      return Optional.empty();
    }
    int index = secureRandom.nextInt(availableJobworkers.size());
    return Optional.of(availableJobworkers.get(index).getUuid());
  }
}
