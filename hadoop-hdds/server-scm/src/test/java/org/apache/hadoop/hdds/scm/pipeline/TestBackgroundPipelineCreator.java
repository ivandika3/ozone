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

package org.apache.hadoop.hdds.scm.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManager;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.SCMService.Event;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.junit.jupiter.api.Test;

/**
 * Tests for BackgroundPipelineCreator replication config selection.
 */
public class TestBackgroundPipelineCreator {
  private static final ReplicationConfig RATIS_THREE =
      RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE);

  @Test
  public void testEcDefaultReplicationWithoutRatisThreeFlagCreatesNoPipelines()
      throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_REPLICATION_TYPE,
        HddsProtos.ReplicationType.EC.name());
    conf.set(OzoneConfigKeys.OZONE_REPLICATION, "rs-3-2-1024k");
    conf.setBoolean(ScmConfigKeys.OZONE_SCM_PIPELINE_CREATE_RATIS_THREE,
        false);

    BackgroundPipelineCreator creator = new BackgroundPipelineCreator(
        mock(PipelineManager.class), conf, mock(SCMContext.class),
        Clock.systemUTC());

    List<ReplicationConfig> configs = creator.getReplicationConfigs(false);

    assertTrue(configs.isEmpty());
  }

  @Test
  public void testEcDefaultReplicationWithRatisThreeFlag() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_REPLICATION_TYPE,
        HddsProtos.ReplicationType.EC.name());
    conf.set(OzoneConfigKeys.OZONE_REPLICATION, "rs-3-2-1024k");
    conf.setBoolean(ScmConfigKeys.OZONE_SCM_PIPELINE_CREATE_RATIS_THREE,
        true);

    BackgroundPipelineCreator creator = new BackgroundPipelineCreator(
        mock(PipelineManager.class), conf, mock(SCMContext.class),
        Clock.systemUTC());

    List<ReplicationConfig> configs = creator.getReplicationConfigs(false);

    assertEquals(1, configs.size());
    assertTrue(configs.stream()
        .anyMatch(c -> RatisReplicationConfig.hasFactor(c,
            HddsProtos.ReplicationFactor.THREE)));
    assertFalse(configs.stream().anyMatch(c ->
        c.getReplicationType() == HddsProtos.ReplicationType.EC));
  }

  @Test
  public void testRatisDefaultReplicationBehaviorUnchanged() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_REPLICATION_TYPE,
        HddsProtos.ReplicationType.RATIS.name());

    BackgroundPipelineCreator creator = new BackgroundPipelineCreator(
        mock(PipelineManager.class), conf, mock(SCMContext.class),
        Clock.systemUTC());

    List<ReplicationConfig> configs = creator.getReplicationConfigs(false);

    assertEquals(1, configs.size());
    assertTrue(RatisReplicationConfig.hasFactor(configs.get(0),
        HddsProtos.ReplicationFactor.THREE));
  }

  @Test
  public void testInvalidDefaultReplicationConfigCreatesNoPipelines() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_REPLICATION_TYPE,
        HddsProtos.ReplicationType.RATIS.name());
    conf.set(OzoneConfigKeys.OZONE_REPLICATION, "invalid-replication-value");

    BackgroundPipelineCreator creator =
        new BackgroundPipelineCreator(mock(PipelineManager.class), conf,
            mock(SCMContext.class), Clock.systemUTC());

    List<ReplicationConfig> configs = creator.getReplicationConfigs(false);

    assertTrue(configs.isEmpty());
  }

  @Test
  public void testScrubberClosedPipelinesTriggerOneShotRunInSafeMode() {
    OzoneConfiguration conf = new OzoneConfiguration();
    // The one-shot run should trigger pipeline creation even if background creation is disabled in safemode.
    conf.setBoolean(HddsConfigKeys.HDDS_SCM_SAFEMODE_PIPELINE_CREATION, false);
    SCMContext scmContext = mock(SCMContext.class);
    when(scmContext.isLeader()).thenReturn(true);
    when(scmContext.isLeaderReady()).thenReturn(true);
    when(scmContext.isInSafeMode()).thenReturn(true);

    BackgroundPipelineCreator creator = new BackgroundPipelineCreator(
        mock(PipelineManager.class), conf, scmContext, Clock.systemUTC());
    creator.notifyStatusChanged();
    // Since creation in safemode is disabled outside of one-shot runs, this should not trigger a run.
    assertFalse(creator.shouldRun());

    // A relevant event should trigger a one-shot run.
    creator.notifyEventTriggered(Event.SCRUBBER_CLOSED_PIPELINES);
    assertTrue(creator.shouldRun());
    // The one-shot run is consumed.
    assertFalse(creator.shouldRun());
  }

  @Test
  public void testAdmittedDrCreationCanFinishAfterDrDisablement() throws Exception {
    AtomicBoolean drEnabled = new AtomicBoolean(true);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    BackgroundPipelineCreator creator = newDrAwareCreator(pipelineManager, drEnabled);
    CountDownLatch creationStarted = new CountDownLatch(1);
    CountDownLatch resumeCreation = new CountDownLatch(1);
    CountDownLatch creationFinished = new CountDownLatch(1);
    AtomicBoolean enabledAtCompletion = new AtomicBoolean(true);
    Pipeline pipeline = MockPipeline.createPipeline(3).toBuilder().setDrEnabled(true).build();
    doAnswer(invocation -> {
      creationStarted.countDown();
      if (!resumeCreation.await(10, TimeUnit.SECONDS)) {
        throw new IOException("Timed out waiting to resume creation");
      }
      enabledAtCompletion.set(drEnabled.get());
      creationFinished.countDown();
      return pipeline;
    }).when(pipelineManager).createPipeline(RATIS_THREE, true);

    creator.notifyEventTriggered(Event.NEW_NODE_HANDLER_TRIGGERED);
    creator.start();
    try {
      assertTrue(creationStarted.await(10, TimeUnit.SECONDS));
      drEnabled.set(false);
      resumeCreation.countDown();
      assertTrue(creationFinished.await(10, TimeUnit.SECONDS));
      creator.stop();
      assertFalse(enabledAtCompletion.get());
      verify(pipelineManager, times(1)).createPipeline(RATIS_THREE, true);
    } finally {
      resumeCreation.countDown();
      creator.stop();
    }
  }

  @Test
  public void testDrDisablementBeforeAdmissionSkipsDrCreation() throws Exception {
    AtomicBoolean drEnabled = new AtomicBoolean(true);
    PipelineManager pipelineManager = mock(PipelineManager.class);
    BackgroundPipelineCreator creator = newDrAwareCreator(pipelineManager, drEnabled);
    CountDownLatch nonDrCreationStarted = new CountDownLatch(1);
    doAnswer(invocation -> {
      drEnabled.set(false);
      nonDrCreationStarted.countDown();
      throw new IOException("Pipeline capacity exhausted");
    }).when(pipelineManager).createPipeline(RATIS_THREE);

    creator.notifyEventTriggered(Event.NEW_NODE_HANDLER_TRIGGERED);
    creator.start();
    try {
      assertTrue(nonDrCreationStarted.await(10, TimeUnit.SECONDS));
    } finally {
      creator.stop();
    }
    verify(pipelineManager, never()).createPipeline(any(), eq(true));
  }

  private static BackgroundPipelineCreator newDrAwareCreator(PipelineManager pipelineManager,
      AtomicBoolean drEnabled) throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setTimeDuration(ScmConfigKeys.OZONE_SCM_PIPELINE_CREATION_INTERVAL, 1, TimeUnit.HOURS);
    conf.setBoolean(ScmConfigKeys.OZONE_SCM_PIPELINE_AUTO_CREATE_FACTOR_ONE, false);
    StorageContainerManager scm = mock(StorageContainerManager.class);
    SCMDRReplicationManager drManager = mock(SCMDRReplicationManager.class);
    when(scm.getScmDRReplicationManager()).thenReturn(drManager);
    when(drManager.isEnabled()).thenAnswer(invocation -> drEnabled.get());
    SCMContext scmContext = mock(SCMContext.class);
    when(scmContext.getScm()).thenReturn(scm);
    when(scmContext.isLeader()).thenReturn(true);
    when(scmContext.isLeaderReady()).thenReturn(true);
    when(scmContext.isInSafeMode()).thenReturn(false);
    when(scmContext.threadNamePrefix()).thenReturn("");
    doThrow(new IOException("Pipeline capacity exhausted")).when(pipelineManager).createPipeline(any());
    doThrow(new IOException("Pipeline capacity exhausted")).when(pipelineManager).createPipeline(any(), anyBoolean());
    return new BackgroundPipelineCreator(pipelineManager, conf, scmContext, Clock.systemUTC());
  }
}
