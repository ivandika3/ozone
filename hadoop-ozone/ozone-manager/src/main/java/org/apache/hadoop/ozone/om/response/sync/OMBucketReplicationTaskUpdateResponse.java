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

package org.apache.hadoop.ozone.om.response.sync;

import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.OK;
import static org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.Status.PARTIAL_TASK_UPDATE;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.util.List;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.hdds.utils.db.BatchOperation;
import org.apache.hadoop.ozone.om.OMMetadataManager;
import org.apache.hadoop.ozone.om.helpers.BucketReplicationStage;
import org.apache.hadoop.ozone.om.helpers.OmBatchReplicationTask;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;
import org.apache.hadoop.ozone.om.helpers.OmIncrementalReplicationTask;
import org.apache.hadoop.ozone.om.response.OMClientResponse;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Response for bucket replication task update request.
 */
public class OMBucketReplicationTaskUpdateResponse extends OMClientResponse {
  private static final Logger LOG = LoggerFactory.getLogger(OMBucketReplicationTaskUpdateResponse.class);

  private final BucketReplicationStage replicationStage;
  private final String bucketReplicationId;
  private final List<OmBucketReplicationTaskKey> deletedTaskKeys;
  private final List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>>
      batchReplicationTasks;
  private final List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>>
      incrementalReplicationTasks;

  public OMBucketReplicationTaskUpdateResponse(@Nonnull OMResponse omResponse,
      BucketReplicationStage replicationStage, String bucketReplicationId,
      List<OmBucketReplicationTaskKey> deletedTaskKeys,
      List<Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask>> batchReplicationTasks,
      List<Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask>> incrementalReplicationTasks) {
    super(omResponse);
    this.replicationStage = replicationStage;
    this.bucketReplicationId = bucketReplicationId;
    this.deletedTaskKeys = deletedTaskKeys;
    this.batchReplicationTasks = batchReplicationTasks;
    this.incrementalReplicationTasks = incrementalReplicationTasks;
  }

  /**
   * For when the request is not successful.
   * For a successful request, the other constructor should be used.
   */
  public OMBucketReplicationTaskUpdateResponse(@Nonnull OMResponse omResponse) {
    super(omResponse);
    checkStatusNotOK();
    this.replicationStage = null;
    this.bucketReplicationId = null;
    this.deletedTaskKeys = null;
    this.batchReplicationTasks = null;
    this.incrementalReplicationTasks = null;
  }

  @Override
  public void checkAndUpdateDB(OMMetadataManager omMetadataManager,
                               BatchOperation batchOperation) throws IOException {
    if (getOMResponse().getStatus() == OK ||
        getOMResponse().getStatus() == PARTIAL_TASK_UPDATE) {
      addToDBBatch(omMetadataManager, batchOperation);
    }
  }

  @Override
  public void addToDBBatch(OMMetadataManager omMetadataManager, BatchOperation batchOperation) throws IOException {
    switch (replicationStage) {
    case BATCH_REPLICATION:
      if (deletedTaskKeys != null) {
        for (OmBucketReplicationTaskKey deletedTaskKey: deletedTaskKeys) {
          omMetadataManager.getBatchReplicationTaskTable().deleteWithBatch(batchOperation, deletedTaskKey);
        }
      }
      if (batchReplicationTasks != null) {
        for (Pair<OmBucketReplicationTaskKey, OmBatchReplicationTask> kv : batchReplicationTasks) {
          if (kv.getLeft() == null) {
            LOG.warn("The batch replication task key is null, skipping addToDBBatch");
            continue;
          }
          if (kv.getRight() == null) {
            LOG.warn("The batch replication task value for key {} is null, skipping addToDBBatch", kv.getLeft());
            continue;
          }
          omMetadataManager.getBatchReplicationTaskTable().putWithBatch(batchOperation, kv.getLeft(), kv.getRight());
        }
      }

      break;
    case INCREMENTAL_REPLICATION:
      if (deletedTaskKeys != null) {
        for (OmBucketReplicationTaskKey deletedCommandKey: deletedTaskKeys) {
          omMetadataManager.getIncrementalReplicationTaskTable().deleteWithBatch(batchOperation, deletedCommandKey);
        }
      }
      if (incrementalReplicationTasks != null) {
        for (Pair<OmBucketReplicationTaskKey, OmIncrementalReplicationTask> kv :
            incrementalReplicationTasks) {
          if (kv.getLeft() == null) {
            LOG.warn("The incremental replication task key is null, skipping addToDBBatch");
            continue;
          }
          if (kv.getRight() == null) {
            LOG.warn("The incremental replication task value for key {} is null, skipping addToDBBatch",
                kv.getLeft());
            continue;
          }
          omMetadataManager.getIncrementalReplicationTaskTable().putWithBatch(batchOperation,
              kv.getLeft(), kv.getRight());
        }
      }
      break;
    default:
      LOG.warn("Unsupported replication stage {} for bucket replication {}, skipping addToBatch",
          replicationStage, bucketReplicationId);
    }
  }

}
