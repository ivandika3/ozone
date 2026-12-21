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

import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationArgs;

/**
 * Incremental replication task.
 * TODO(BR): Will be implemented in a follow-up change.
 */
public class IncrementalReplicationTaskImpl implements BucketReplicationTask {

  public IncrementalReplicationTaskImpl(OmBucketReplicationArgs bucketReplicationArgs, OzoneManager ozoneManager,
      BucketReplicationManager bucketReplicationManager) {
  }

  @Override
  public BucketReplicationStage getReplicationStage() {
    return BucketReplicationStage.INCREMENTAL_REPLICATION;
  }

  @Override
  public BucketReplicationStage getNextReplicationStage() {
    return BucketReplicationStage.INCREMENTAL_REPLICATION;
  }

  @Override
  public void preExecute() throws Exception {
  }

  @Override
  public void execute() throws Exception {
  }

  @Override
  public void postExecute() throws Exception {
  }

  @Override
  public long getNextExecuteDelayMs() {
    return 0;
  }
}
