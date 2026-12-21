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

import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.jobworker.command.OMJobworkerCommandManager;

/**
 * Replication task interface that will perform specific replication between
 * source and target buckets.
 */
public interface BucketReplicationTask {

  /**
   * The current replication stage.
   */
  BucketReplicationStage getReplicationStage();

  /**
   * The next replication stage. Can be the stage itself.
   */
  BucketReplicationStage getNextReplicationStage();

  /**
   * The amount of time to wait before the next replication stage execution.
   */
  default long getNextExecuteDelayMs() {
    return 0;
  }

  /**
   * Pre execute phase.
   * TODO(BR): We need to test and ensure that preExecute is idempotent.
   */
  void preExecute() throws Exception;

  /**
   * Execute the replication task using the {@link OMJobworkerCommandManager} to send the command
   * has been sent.
   * The implementation should block until all the replications have been finished.
   */
  void execute() throws Exception;

  /**
   * This is called after the execute phase has been successfully completed.
   */
  void postExecute() throws Exception;
}
