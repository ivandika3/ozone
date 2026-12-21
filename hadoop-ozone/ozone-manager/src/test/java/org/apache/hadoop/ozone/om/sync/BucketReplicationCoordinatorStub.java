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

package org.apache.hadoop.ozone.om.sync;

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.om.sync.BucketReplicationCoordinator.BucketReplicationRunner.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stub for {@link BucketReplicationCoordinator}.
 */
public class BucketReplicationCoordinatorStub extends BucketReplicationCoordinator {

  private static final Logger LOG = LoggerFactory.getLogger(BucketReplicationCoordinatorStub.class);

  private final AtomicBoolean isTaskRunning = new AtomicBoolean(false);

  protected BucketReplicationCoordinatorStub() {
    super();
    start(null);
  }

  @Override
  public boolean isReplicationTaskRunning() {
    return isTaskRunning.get();
  }

  @Override
  public Status getReplicationTaskStatus() {
    return isTaskRunning.get() ? Status.RUNNING : Status.STOPPED;
  }

  @Override
  public void start(OmBucketReplicationInfo bucketReplicationInfo) {
    if (!isTaskRunning.compareAndSet(false, true)) {
      LOG.warn("Starting a task that is already started");
    }
  }

  @Override
  public void stop() {
    if (!isTaskRunning.compareAndSet(true, false)) {
      LOG.warn("Stopping a task that is already stopped");
    }
  }
}
