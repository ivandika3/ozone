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

import static org.apache.hadoop.hdds.protocol.MockDatanodeDetails.randomDatanodeDetails;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.events.SCMEvents;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.server.events.Event;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.ozone.protocol.commands.CommandForDatanode;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.junit.jupiter.api.Test;

class TestSCMDRCommandSink {

  @Test
  void sendsDrCommandThroughNormalDatanodeCommandEvent() {
    RecordingPublisher publisher = new RecordingPublisher();
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails target = randomDatanodeDetails();
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(1L, source, target, 2L);

    new SCMDRCommandSink(publisher, SCMContext.emptyContext())
        .send(target, (SCMCommand<?>)command);

    assertThat(publisher.event).isEqualTo(SCMEvents.DATANODE_COMMAND);
    assertThat(publisher.payload.getDatanodeId()).isEqualTo(target.getID());
    assertThat(publisher.payload.getCommand()).isSameAs(command);
  }

  @Test
  void stampsCommandWithScmLeaderTerm() {
    RecordingPublisher publisher = new RecordingPublisher();
    DatanodeDetails source = randomDatanodeDetails();
    DatanodeDetails target = randomDatanodeDetails();
    DRStartTargetContainerReplicationCommand command =
        new DRStartTargetContainerReplicationCommand(1L, source, target, 2L);

    new SCMDRCommandSink(publisher, SCMContext.emptyContext())
        .send(target, (SCMCommand<?>)command);

    assertThat(command.getTerm()).isEqualTo(SCMContext.INVALID_TERM);
    assertThat(publisher.payload.getCommand()).isSameAs(command);
  }

  @Test
  void rejectsMissingScmContextForProductionConstructor() {
    assertThatThrownBy(() -> new SCMDRCommandSink(
        new RecordingPublisher(), null))
        .isInstanceOf(NullPointerException.class);
  }

  private static final class RecordingPublisher implements EventPublisher {
    private Event<?> event;
    private CommandForDatanode<?> payload;

    @Override
    public <PAYLOAD, EVENT extends Event<PAYLOAD>> void fireEvent(EVENT e,
        PAYLOAD p) {
      this.event = e;
      this.payload = (CommandForDatanode<?>)p;
    }
  }
}
