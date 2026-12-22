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
import java.time.Duration;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.ozone.container.replication.DRBlockResponseHandler;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;

/**
 * Transport used by a DR target to fetch one committed full block from one
 * source datanode.
 */
public interface DRBlockStream {

  /**
   * Fetches one committed block from the given source and passes each streamed
   * response to the handler within the supplied attempt timeout.
   */
  void fetchBlock(DatanodeDetails source,
      ContainerProtos.DRFetchBlockRequestProto request,
      DRBlockResponseHandler handler, Duration timeout) throws IOException;

  /**
   * Releases transport resources associated with a target replication command.
   */
  default void release(DRStartTargetContainerReplicationCommand command) {
  }
}
