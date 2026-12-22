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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.utils.db.RocksDatabaseException;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.metadata.DatanodeStore;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class TestDRBlockDeltaCleaner {

  @Test
  void persistsLatestEofBcsidBeforeDeletingDeltas() throws Exception {
    TestContext test = context();

    DRBlockDeltaCleaner.deleteAll(test.db, test.data);

    InOrder order = inOrder(test.metadataTable, test.deltaTable);
    order.verify(test.metadataTable).put("latest-eof", 20L);
    order.verify(test.deltaTable).deleteRange(anyString(), anyString());
  }

  @Test
  void doesNotDeleteDeltasWhenLatestEofBcsidCannotBePersisted()
      throws Exception {
    TestContext test = context();
    org.mockito.Mockito.doThrow(new RocksDatabaseException("write failed"))
        .when(test.metadataTable).put("latest-eof", 20L);

    assertThatThrownBy(() -> DRBlockDeltaCleaner.deleteAll(test.db, test.data))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("write failed");

    verify(test.deltaTable, never()).deleteRange(anyString(), anyString());
  }

  @Test
  void doesNotDecreaseLatestEofBcsid() throws Exception {
    TestContext test = context();
    when(test.metadataTable.get("latest-eof")).thenReturn(25L);

    DRBlockDeltaCleaner.deleteAll(test.db, test.data);

    verify(test.metadataTable, never()).put("latest-eof", 20L);
    verify(test.deltaTable).deleteRange(anyString(), anyString());
  }

  @SuppressWarnings("unchecked")
  private static TestContext context() throws Exception {
    DBHandle db = mock(DBHandle.class);
    DatanodeStore store = mock(DatanodeStore.class);
    KeyValueContainerData data = mock(KeyValueContainerData.class);
    BlockIterator<DRBlockDeltaRecord> iterator = mock(BlockIterator.class);
    Table<String, Long> metadataTable = mock(Table.class);
    Table<String, DRBlockDeltaRecord> deltaTable = mock(Table.class);
    DRBlockDeltaRecord delta = new DRBlockDeltaRecord(1L, 20L, 2L, 3L, 4L,
        ContainerProtos.BlockData.getDefaultInstance());

    when(db.getStore()).thenReturn(store);
    when(data.getContainerID()).thenReturn(1L);
    when(data.hasSchema(OzoneConsts.SCHEMA_V3)).thenReturn(true);
    when(data.getDRLatestEofBcsIdKey()).thenReturn("latest-eof");
    when(data.startKeyEmpty()).thenReturn("container-start");
    when(store.getBlockDeltaIterator(1L)).thenReturn(iterator);
    when(store.getMetadataTable()).thenReturn(metadataTable);
    when(store.getDRBlockDeltaTable()).thenReturn(deltaTable);
    when(iterator.hasNext()).thenReturn(true, false);
    when(iterator.nextBlock()).thenReturn(delta);
    when(metadataTable.get("latest-eof")).thenReturn(null);
    return new TestContext(db, data, metadataTable, deltaTable);
  }

  private static final class TestContext {
    private final DBHandle db;
    private final KeyValueContainerData data;
    private final Table<String, Long> metadataTable;
    private final Table<String, DRBlockDeltaRecord> deltaTable;

    private TestContext(DBHandle db, KeyValueContainerData data,
        Table<String, Long> metadataTable,
        Table<String, DRBlockDeltaRecord> deltaTable) {
      this.db = db;
      this.data = data;
      this.metadataTable = metadataTable;
      this.deltaTable = deltaTable;
    }
  }
}
