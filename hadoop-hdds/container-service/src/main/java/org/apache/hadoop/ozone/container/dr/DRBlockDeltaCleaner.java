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

import static org.apache.hadoop.ozone.OzoneConsts.SCHEMA_V3;
import static org.apache.hadoop.ozone.container.metadata.DatanodeSchemaThreeDBDefinition.getContainerKeyPrefix;

import java.io.IOException;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;

/**
 * Deletes all source-side DR block delta records for a container.
 * DR block deltas are only recorded for schema V3 containers.
 */
final class DRBlockDeltaCleaner {
  private DRBlockDeltaCleaner() {
  }

  static boolean deleteAll(DBHandle db, KeyValueContainerData containerData)
      throws IOException {
    if (!containerData.hasSchema(SCHEMA_V3)) {
      return false;
    }
    long containerID = containerData.getContainerID();

    // We first keep track of the last EOF BCSID based the last block delta with the highest BCSID
    long latestEofBcsId = 0L;
    try (BlockIterator<DRBlockDeltaRecord> iterator = db.getStore().getBlockDeltaIterator(containerID)) {
      while (iterator.hasNext()) {
        DRBlockDeltaRecord record = iterator.nextBlock();
        latestEofBcsId = Math.max(latestEofBcsId, record.getBlockCommitSequenceId());
      }
    }
    if (latestEofBcsId == 0L) {
      return false;
    }
    persistLatestEofBcsId(db, containerData, latestEofBcsId);

    // Now we delete the block delta table
    db.getStore().getDRBlockDeltaTable().deleteRange(
        containerData.startKeyEmpty(), getContainerKeyPrefix(containerID + 1));
    return true;
  }

  /**
   * Remembers the latest EOF BCSID before its delta is deleted. If an empty
   * target later requests this closed container, the source uses this value to
   * detect that committed blocks existed and require a full copy. Without it,
   * the empty delta table could be mistaken for a container with no committed
   * blocks, allowing the empty target to advance and pass validation.
   *
   * <p>For example, suppose the source has an EOF block at BCSID 120 followed
   * by non-EOF PutBlocks through BCSID 140. After its delta records are
   * deleted, this marker remains 120. A target at BCSID 0 must therefore fall
   * back to a full copy instead of advancing to 140 with no live blocks. The
   * marker also prevents source checksum calculation from treating the
   * deleted EOF history as an empty committed block set. Otherwise, the empty
   * target and incomplete source checksum could match, allowing a DR replica
   * that is missing committed blocks to pass validation and be promoted.
   *
   * <p>The container BCSID cannot replace this marker. A container at BCSID
   * 140 may contain only non-EOF PutBlocks and legitimately have no EOF
   * deltas. Treating its container BCSID as proof of deleted EOF history would
   * trigger an unnecessary full copy.
   */
  private static void persistLatestEofBcsId(DBHandle db,
      KeyValueContainerData containerData, long latestEofBcsId)
      throws IOException {
    String key = containerData.getDRLatestEofBcsIdKey();
    Long persisted = db.getStore().getMetadataTable().get(key);
    if (persisted == null || latestEofBcsId > persisted) {
      db.getStore().getMetadataTable().put(key, latestEofBcsId);
    }
  }

}
