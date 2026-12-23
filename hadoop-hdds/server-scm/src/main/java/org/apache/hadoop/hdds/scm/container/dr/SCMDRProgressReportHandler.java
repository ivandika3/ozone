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

import java.util.Objects;
import java.util.function.LongSupplier;
import org.apache.hadoop.hdds.scm.server.SCMDatanodeHeartbeatDispatcher.DRContainerReplicationReportFromDatanode;
import org.apache.hadoop.hdds.server.events.EventHandler;
import org.apache.hadoop.hdds.server.events.EventPublisher;
import org.apache.hadoop.util.Time;

/**
 * Forwards target-datanode DR progress reports to the DR replication manager.
 * Progress tracking and any resulting promotion reevaluation are owned by the
 * manager.
 */
public class SCMDRProgressReportHandler implements
    EventHandler<DRContainerReplicationReportFromDatanode> {
  private final SCMDRReplicationManager drReplicationManager;
  private final LongSupplier clock;

  public SCMDRProgressReportHandler(SCMDRReplicationManager manager) {
    this(manager, Time::now);
  }

  SCMDRProgressReportHandler(SCMDRReplicationManager manager,
      LongSupplier clock) {
    this.drReplicationManager = Objects.requireNonNull(manager, "manager");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public void onMessage(DRContainerReplicationReportFromDatanode report,
      EventPublisher publisher) {
    Objects.requireNonNull(report, "report");
    drReplicationManager.handleProgressReport(
        report.getDatanodeDetails(),
        report.getReport(), clock.getAsLong());
  }
}
