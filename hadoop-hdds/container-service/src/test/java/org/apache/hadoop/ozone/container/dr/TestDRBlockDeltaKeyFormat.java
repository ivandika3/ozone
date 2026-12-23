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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.container.common.impl.ContainerLayoutVersion;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.metadata.DatanodeSchemaThreeDBDefinition;
import org.junit.jupiter.api.Test;

/**
 * Tests for the DR block delta RocksDB key format.
 */
public class TestDRBlockDeltaKeyFormat {

  @Test
  public void keyUsesSchemaThreeContainerPrefix() {
    KeyValueContainerData containerData = containerData(
        OzoneConsts.SCHEMA_V3, 1L);
    String prefix = DatanodeSchemaThreeDBDefinition.getContainerKeyPrefix(1L);

    String key = containerData.getDRBlockDeltaKey(2L, 100L);

    assertTrue(key.startsWith(prefix));
    assertEquals(Long.BYTES * 2, key.substring(prefix.length()).length());
  }

  @Test
  public void keySortsBCSIDNumericallyInsteadOfLexicographically() {
    KeyValueContainerData containerData = containerData(
        OzoneConsts.SCHEMA_V3, 1L);
    String bcsId100 = containerData.getDRBlockDeltaKey(100L, 1L);
    String bcsId2 = containerData.getDRBlockDeltaKey(2L, 1L);

    List<String> keys = Arrays.asList(bcsId100, bcsId2);
    keys.sort(String::compareTo);

    assertEquals(Arrays.asList(bcsId2, bcsId100), keys);
  }

  @Test
  public void prefixSelectsOnlyTheRequestedContainer() {
    KeyValueContainerData container2Data = containerData(
        OzoneConsts.SCHEMA_V3, 2L);
    KeyValueContainerData container20Data = containerData(
        OzoneConsts.SCHEMA_V3, 20L);

    String prefix = DatanodeSchemaThreeDBDefinition.getContainerKeyPrefix(2L);
    String container2 = container2Data.getDRBlockDeltaKey(1L, 1L);
    String container20 = container20Data.getDRBlockDeltaKey(1L, 1L);

    assertTrue(container2.startsWith(prefix));
    assertFalse(container20.startsWith(prefix));
  }

  private static KeyValueContainerData containerData(
      String schemaVersion, long containerID) {
    KeyValueContainerData containerData = new KeyValueContainerData(
        containerID, ContainerLayoutVersion.FILE_PER_BLOCK, 1024,
        "pipeline", "node");
    containerData.setSchemaVersion(schemaVersion);
    return containerData;
  }
}
