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

import java.io.IOException;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;

/**
 * Writes validated chunk payloads that belong to one fetched DR full block.
 *
 * <p>The transport layer still frames block data as chunk payloads, while the
 * replication boundary is the complete committed block. Implementations are
 * expected to preserve the order supplied by the block fetch scheduler.</p>
 */
@FunctionalInterface
public interface ContainerDRBlockPayloadWriter {

  /**
   * Writes one chunk payload from the fetched full block.
   */
  void write(ContainerProtos.DRChunkPayloadProto payload) throws IOException;
}
