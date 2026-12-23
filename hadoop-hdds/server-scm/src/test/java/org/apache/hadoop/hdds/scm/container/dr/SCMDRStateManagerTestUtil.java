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

package org.apache.hadoop.hdds.scm.container.dr;

import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.NoSuchElementException;
import org.apache.hadoop.hdds.scm.metadata.DBTransactionBuffer;
import org.apache.hadoop.hdds.utils.db.Table;

/**
 * Test-only factory for a DR state manager without durable storage.
 */
public final class SCMDRStateManagerTestUtil {
  private SCMDRStateManagerTestUtil() {
  }

  public static SCMDRStateManager newInMemoryStateManager() {
    try {
      return new SCMDRStateManagerImpl(emptyTable(), emptyTable(), emptyTable(),
          mock(DBTransactionBuffer.class));
    } catch (IOException ex) {
      throw new AssertionError(ex);
    }
  }

  private static <KEY, VALUE> Table<KEY, VALUE> emptyTable()
      throws IOException {
    Table<KEY, VALUE> table = mock(Table.class);
    doAnswer(invocation -> emptyIterator()).when(table).iterator();
    return table;
  }

  private static <KEY, VALUE> Table.KeyValueIterator<KEY, VALUE> emptyIterator() {
    return new Table.KeyValueIterator<KEY, VALUE>() {
      @Override
      public void seekToFirst() {
      }

      @Override
      public void seekToLast() {
      }

      @Override
      public Table.KeyValue<KEY, VALUE> seek(KEY key) {
        return null;
      }

      @Override
      public void removeFromDB() {
      }

      @Override
      public boolean hasNext() {
        return false;
      }

      @Override
      public Table.KeyValue<KEY, VALUE> next() {
        throw new NoSuchElementException();
      }

      @Override
      public void close() {
      }
    };
  }
}
