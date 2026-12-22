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

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.replication.ReplicationManager;
import org.apache.hadoop.hdds.scm.events.SCMEvents;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.ozone.protocol.commands.CommandForDatanode;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends DR commands through SCM's normal datanode command queue, and full
 * copies of DR containers through the ReplicationManager.
 */
public class SCMDRCommandSink implements SCMDRReplicationManager.CommandSink {
  private static final Logger LOG =
      LoggerFactory.getLogger(SCMDRCommandSink.class);

  private final EventPublisher eventPublisher;
  private final SCMContext scmContext;
  private final Supplier<ReplicationManager> replicationManager;

  public SCMDRCommandSink(EventPublisher eventPublisher,
      SCMContext scmContext) {
    this(eventPublisher, scmContext, () -> null);
  }

  /**
   * @param replicationManager supplies the ReplicationManager, which is
   *     created after the DR replication manager in SCM.
   */
  public SCMDRCommandSink(EventPublisher eventPublisher, SCMContext scmContext,
      Supplier<ReplicationManager> replicationManager) {
    this.eventPublisher = Objects.requireNonNull(eventPublisher, "eventPublisher");
    this.scmContext = Objects.requireNonNull(scmContext, "scmContext");
    this.replicationManager = Objects.requireNonNull(replicationManager, "replicationManager");
  }

  @Override
  public void send(DatanodeDetails target, SCMCommand<?> command) {
    try {
      command.setTerm(scmContext.getTermOfLeader());
    } catch (NotLeaderException nle) {
      LOG.warn("Skip sending DR command {}, since current SCM is not leader.",
          command.getType(), nle);
      return;
    }
    LOG.debug("Queueing DR command {} to {}", command.getType(),
        target.getUuidString());
    eventPublisher.fireEvent(SCMEvents.DATANODE_COMMAND,
        new CommandForDatanode<>(target, command));
  }

  @Override
  public void sendReplicateContainerCommand(ContainerInfo container, List<DatanodeDetails> sources,
      DatanodeDetails target) throws IOException {
    ReplicationManager rm = replicationManager.get();
    if (rm == null) {
      throw new IOException("ReplicationManager is not available");
    }
    rm.sendThrottledReplicationCommand(container, sources, target, 0);
  }
}
