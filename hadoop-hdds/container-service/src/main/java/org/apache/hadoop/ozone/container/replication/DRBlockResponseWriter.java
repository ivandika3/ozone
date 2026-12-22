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

package org.apache.hadoop.ozone.container.replication;

import java.io.IOException;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;

/**
 * Writes DR full-block fetch responses from the source side.
 *
 * <p>The source implementation uses this transport-neutral writer to emit one
 * or more response batches without depending on a concrete RPC implementation.</p>
 */
@FunctionalInterface
public interface DRBlockResponseWriter {

  /**
   * Writes one response batch for a DR full-block fetch.
   */
  void write(ContainerProtos.DRFetchBlockResponseProto response)
      throws IOException;

  /**
   * Returns whether the caller has abandoned this block fetch.
   */
  default boolean isCancelled() {
    return false;
  }
}
