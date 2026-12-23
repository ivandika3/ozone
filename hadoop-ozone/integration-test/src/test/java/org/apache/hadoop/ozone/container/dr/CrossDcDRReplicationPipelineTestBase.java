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

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_ADMIN_MONITOR_INTERVAL;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HEARTBEAT_PROCESS_INTERVAL;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NETWORK_TOPOLOGY_SCHEMA_FILE;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_PIPELINE_DESTROY_TIMEOUT;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_PIPELINE_PLACEMENT_IMPL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_PIPELINE_SCRUB_INTERVAL;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_STALENODE_INTERVAL;
import static org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManagerTestUtil.getProgress;
import static org.apache.hadoop.hdds.scm.net.NetConstants.DATACENTER_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;
import static org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils.genSetHostMapCommand;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_FS_HSYNC_ENABLED;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_HBASE_ENHANCEMENTS_ALLOWED;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_CLOSE_CONTAINER_WAIT_DURATION;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.HddsConfigKeys;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.common.helpers.ContainerWithPipeline;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRProgressCheckpoint;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRProgressState;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationConfig;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationManager;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDataRecovery;
import org.apache.hadoop.hdds.scm.ha.SCMService.Event;
import org.apache.hadoop.hdds.scm.metadata.SCMDBDefinition;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.net.NodeSchemaManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.scm.pipeline.PipelinePlacementDataCenterAware;
import org.apache.hadoop.hdds.scm.pipeline.PipelinePlacementPolicy;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.HddsDatanodeService;
import org.apache.hadoop.ozone.MiniOzoneCluster;
import org.apache.hadoop.ozone.MiniOzoneHAClusterImpl;
import org.apache.hadoop.ozone.UniformDatanodesFactory;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.io.OzoneInputStream;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.container.common.helpers.BlockData;
import org.apache.hadoop.ozone.container.common.interfaces.BlockIterator;
import org.apache.hadoop.ozone.container.common.interfaces.Container;
import org.apache.hadoop.ozone.container.common.interfaces.DBHandle;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainer;
import org.apache.hadoop.ozone.container.keyvalue.KeyValueContainerData;
import org.apache.hadoop.ozone.container.keyvalue.helpers.BlockUtils;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DROption;
import org.apache.ozone.test.GenericTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * End-to-end coverage for the cross-DC DR write pipeline.
 */
@SuppressWarnings("VisibilityModifier")
abstract class CrossDcDRReplicationPipelineTestBase {

  static final String OM_SERVICE_ID = "om-service-test1";
  static final String SCM_SERVICE_ID = "scm-service-test1";
  static final int NUM_OF_OMS = 3;
  static final int NUM_OF_SCMS = 3;
  static final int BLOCK_SIZE = 4 * 1024 * 1024;

  MiniOzoneHAClusterImpl cluster;
  OzoneClient client;
  OzoneBucket bucket;

  @BeforeAll
  static void setLogLevel() {
    String[] loggerNames = {
        SCMDRReplicationManager.class.getName(),
        "org.apache.hadoop.hdds.scm.container.dr.SCMDRStateManagerImpl",
        "org.apache.hadoop.hdds.scm.container.dr.SCMDRPlacementPolicy",
        "org.apache.hadoop.hdds.scm.container.dr.SCMDRCommandSink",
        "org.apache.hadoop.hdds.scm.container.dr.SCMDRStaleReplicaCleanupHandler",
        "org.apache.hadoop.ozone.container.dr.DRStartTargetContainerReplicationCommandHandler",
        "org.apache.hadoop.ozone.container.dr.DRPromoteTargetContainerCommandHandler",
        "org.apache.hadoop.ozone.container.dr.DRCleanupSourceDeltasCommandHandler",
        "org.apache.hadoop.ozone.container.dr.DRCleanupStaleTargetContainerCommandHandler",
        "org.apache.hadoop.ozone.container.dr.DRBlockDeltaRetentionService",
        "org.apache.hadoop.ozone.container.dr.ContainerDRApplyManager",
        "org.apache.hadoop.ozone.container.dr.ContainerDRGrpcBlockStream",
        "org.apache.hadoop.ozone.container.dr.ContainerDRGrpcDeltaPuller",
        "org.apache.hadoop.ozone.container.dr.ContainerDRTargetTask"
    };
    for (String loggerName : loggerNames) {
      GenericTestUtils.setLogLevel(
          LoggerFactory.getLogger(loggerName), Level.DEBUG);
    }
  }

  @BeforeEach
  void setUp() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OZONE_SCM_NETWORK_TOPOLOGY_SCHEMA_FILE,
        "network-topology-dc.xml");
    conf.setClass(OZONE_SCM_PIPELINE_PLACEMENT_IMPL_KEY,
        PipelinePlacementDataCenterAware.class, PipelinePlacementPolicy.class);
    conf.setClass(OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY,
        SCMContainerPlacementDataRecovery.class,
        org.apache.hadoop.hdds.scm.PlacementPolicy.class);
    conf.setBoolean(OZONE_HBASE_ENHANCEMENTS_ALLOWED, true);
    conf.setBoolean("ozone.client.hbase.enhancements.allowed", true);
    conf.setBoolean(OZONE_FS_HSYNC_ENABLED, true);
    conf.setStorageSize(OZONE_SCM_BLOCK_SIZE, BLOCK_SIZE, StorageUnit.BYTES);
    conf.set(OZONE_SCM_CLOSE_CONTAINER_WAIT_DURATION, "2s");
    conf.setBoolean(HddsConfigKeys.HDDS_SCM_SAFEMODE_ENABLED, false);
    conf.setTimeDuration(HddsConfigKeys.HDDS_HEARTBEAT_INTERVAL,
        1, TimeUnit.SECONDS);
    conf.setTimeDuration(OZONE_SCM_HEARTBEAT_PROCESS_INTERVAL,
        1, TimeUnit.SECONDS);
    conf.setTimeDuration(OZONE_SCM_STALENODE_INTERVAL,
        30, TimeUnit.SECONDS);
    conf.setTimeDuration(HddsConfigKeys.HDDS_CONTAINER_REPORT_INTERVAL,
        1, TimeUnit.SECONDS);
    conf.setTimeDuration(HddsConfigKeys.HDDS_PIPELINE_REPORT_INTERVAL,
        1, TimeUnit.SECONDS);
    conf.setTimeDuration(OZONE_SCM_DATANODE_ADMIN_MONITOR_INTERVAL,
        1, TimeUnit.SECONDS);
    conf.set(OZONE_SCM_PIPELINE_SCRUB_INTERVAL, "2s");
    conf.set(OZONE_SCM_PIPELINE_DESTROY_TIMEOUT, "5s");
    conf.setTimeDuration(HddsConfigKeys.HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT,
        0, TimeUnit.SECONDS);
    conf.setTimeDuration("hdds.container.ratis.server.rpc.request.timeout",
        5, TimeUnit.SECONDS);
    conf.setTimeDuration("hdds.datanode.dr.replication.delta.fetch.timeout",
        5, TimeUnit.SECONDS);
    conf.setTimeDuration(
        "hdds.datanode.dr.replication.block.fetch.attempt.timeout",
        5, TimeUnit.SECONDS);
    conf.setTimeDuration("hdds.datanode.dr.replication.block.fetch.timeout",
        15, TimeUnit.SECONDS);
    conf.setTimeDuration("hdds.scm.dr.replication.reconciliation.interval",
        1, TimeUnit.SECONDS);
    conf.setTimeDuration(
        "hdds.scm.dr.replication.target.unresponsive.timeout",
        3, TimeUnit.SECONDS);
    conf.setBoolean(
        "hdds.scm.dr.replication.rpo.reassignment.enabled", true);
    conf.setTimeDuration(
        "hdds.scm.dr.replication.wait.after.safe.mode.exit",
        0, TimeUnit.MILLISECONDS);
    conf.setTimeDuration(
        "hdds.scm.dr.replication.promoted.assignment.retention",
        0, TimeUnit.MILLISECONDS);
    NodeSchemaManager.getInstance().init(new NodeSchema[] {
        ROOT_SCHEMA, DATACENTER_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA}, false);
    cluster = (MiniOzoneHAClusterImpl) MiniOzoneCluster.newHABuilder(conf)
        .setOMServiceId(OM_SERVICE_ID)
        .setSCMServiceId(SCM_SERVICE_ID)
        .setNumOfOzoneManagers(NUM_OF_OMS)
        .setNumOfStorageContainerManagers(NUM_OF_SCMS)
        .setNumOfActiveSCMs(NUM_OF_SCMS)
        .setNumDatanodes(6)
        // setRacks gives the datanodes synthetic hostnames which only SCM uses for topology resolution.
        // Datanodes and clients must connect by IP address, as the synthetic hostnames do not resolve locally.
        .setDatanodeFactory(datanodeFactoryWithoutHostname())
        .setRacks(new String[] {"/dc0/rack1", "/dc0/rack2", "/dc0/rack3", "/dc0/rack4", "/dc1/rack1", "/dc1/rack2"})
        .build();
    cluster.waitForClusterToBeReady();
    waitForOpenRatisThreePipeline(cluster);
    configureDRHostMap(cluster);
    OzoneConfiguration clientConf = new OzoneConfiguration(conf);
    clientConf.setBoolean(HddsConfigKeys.HDDS_DATANODE_USE_DN_HOSTNAME, false);
    client = OzoneClientFactory.getRpcClient(clientConf);
    cluster.getStorageContainerLocationClient().setDRFeatureFlag(true);
    replaceNonDrPipelines(cluster);
    bucket = createBucket(client);
  }

  private static MiniOzoneCluster.DatanodeFactory datanodeFactoryWithoutHostname() {
    UniformDatanodesFactory factory = UniformDatanodesFactory.newBuilder().build();
    return conf -> {
      OzoneConfiguration dnConf = factory.apply(conf);
      dnConf.setBoolean(HddsConfigKeys.HDDS_DATANODE_USE_DN_HOSTNAME, false);
      return dnConf;
    };
  }

  @AfterEach
  void tearDown() throws Exception {
    IOUtils.closeQuietly(client);
    if (cluster != null) {
      cluster.shutdown();
    }
  }

  static OzoneBucket createBucket(OzoneClient client)
      throws IOException {
    String volumeName = "vol";
    String bucketName = "bucket";
    client.getObjectStore().createVolume(volumeName);
    client.getObjectStore().getVolume(volumeName).createBucket(bucketName,
        BucketArgs.newBuilder().setDrOption(DROption.DR_ENABLED).build());
    return client.getObjectStore().getVolume(volumeName).getBucket(bucketName);
  }

  static byte[] concatenate(byte[] first, byte[] second) {
    byte[] result = Arrays.copyOf(first, first.length + second.length);
    System.arraycopy(second, 0, result, first.length, second.length);
    return result;
  }

  static final class ContinuousKeyWriter implements AutoCloseable {
    private final OzoneOutputStream key;
    private final byte[] record;
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final ByteArrayOutputStream written = new ByteArrayOutputStream();
    private Thread thread;

    ContinuousKeyWriter(OzoneOutputStream key, byte[] record) {
      this.key = key;
      this.record = record;
    }

    void start() {
      thread = new Thread(this::writeUntilStopped,
          "dr-continuous-key-writer");
      thread.start();
    }

    void awaitFirstWrite() throws Exception {
      awaitWriteAfter(0);
    }

    void awaitWriteAfter(int previousByteCount) throws Exception {
      GenericTestUtils.waitFor(() -> {
        assertHealthy();
        synchronized (written) {
          return written.size() > previousByteCount;
        }
      }, 100, 60_000);
    }

    private void writeUntilStopped() {
      try {
        while (!stopped.get()) {
          key.write(record);
          synchronized (written) {
            written.write(record);
          }
          TimeUnit.MILLISECONDS.sleep(100);
        }
      } catch (Throwable t) {
        if (!stopped.get()) {
          failure.set(t);
        }
      }
    }

    private void assertHealthy() {
      Throwable error = failure.get();
      if (error != null) {
        throw new AssertionError("Continuous writer failed", error);
      }
    }

    byte[] getWrittenData() {
      synchronized (written) {
        return written.toByteArray();
      }
    }

    int getWrittenByteCount() {
      synchronized (written) {
        return written.size();
      }
    }

    @Override
    public void close() throws Exception {
      stopAndJoin();
      assertHealthy();
    }

    private void stopAndJoin() throws InterruptedException {
      stopped.set(true);
      thread.join(TimeUnit.SECONDS.toMillis(30));
      assertThat(thread.isAlive()).isFalse();
    }
  }

  static Container<?> hostReplicaAtBcsId(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID, long bcsId) {
    Container<?> hostReplica = hostReplica(cluster, sourceDns, containerID);
    if (hostReplica != null &&
        hostReplica.getContainerData().getBlockCommitSequenceId() >= bcsId) {
      return hostReplica;
    }
    return null;
  }

  static Container<?> hostReplica(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    return hostReplicas(cluster, sourceDns, containerID).stream()
        .findFirst()
        .orElse(null);
  }

  static List<Container<?>> hostReplicas(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    return cluster.getHddsDatanodes().stream()
        .filter(service -> service.getDatanodeDetails().getNetworkLocation()
            .startsWith("/dc1/"))
        .map(service -> service.getDatanodeStateMachine()
            .getContainer()
            .getContainerSet()
            .getContainer(containerID))
        .filter(container -> container != null)
        .collect(Collectors.toList());
  }

  static long normalHostReplicaCount(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    return hostReplicas(cluster, sourceDns, containerID).stream()
        .filter(container -> !container.getContainerData().isDrReplica())
        .count();
  }

  static Container<?> hostReplicaClosedAtBcsId(
      MiniOzoneCluster cluster, List<DatanodeDetails> sourceDns,
      long containerID, long bcsId) {
    Container<?> hostReplica = hostReplicaAtBcsId(cluster, sourceDns,
        containerID, bcsId);
    if (hostReplica == null ||
        hostReplica.getContainerState() !=
            ContainerProtos.ContainerDataProto.State.CLOSED) {
      return null;
    }
    return hostReplica;
  }

  static void waitForSourceReplicasClosed(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID)
      throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        String pending = pendingSourceReplicaClosure(cluster, sourceDns,
            containerID);
        pendingState.set(pending);
        return pending == null;
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Source replicas were not closed for " +
          "container " + containerID + ": " + pendingState.get(), e);
    }
  }

  static String pendingSourceReplicaClosure(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    triggerHeartbeats(cluster);
    for (DatanodeDetails sourceDn : sourceDns) {
      Container<?> container = dnContainer(cluster, sourceDn, containerID);
      if (container == null) {
        return sourceDn.getUuidString() + " has no source replica";
      }
      if (container.getContainerState() !=
          ContainerProtos.ContainerDataProto.State.CLOSED) {
        return sourceDn.getUuidString() + " source replica is " +
            container.getContainerState();
      }
    }
    return null;
  }

  static void waitForHostReplicaPromotion(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID, long bcsId)
      throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        Container<?> hostReplica = hostReplica(cluster, sourceDns, containerID);
        pendingState.set(describeHostReplica(hostReplica, bcsId));
        return hostReplica != null &&
            hostReplica.getContainerData().getBlockCommitSequenceId() >= bcsId &&
            hostReplica.getContainerState() ==
                ContainerProtos.ContainerDataProto.State.CLOSED &&
            !hostReplica.getContainerData().isDrReplica();
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Host DR replica was not promoted for " +
          "container " + containerID + ": " + pendingState.get(), e);
    }
  }

  static void waitForHostDatanodePromotion(MiniOzoneCluster cluster,
      DatanodeDetails hostDn, long containerID, long bcsId)
      throws TimeoutException, InterruptedException {
    GenericTestUtils.waitFor(() -> {
      Container<?> replica = dnContainer(cluster, hostDn, containerID);
      return replica != null &&
          replica.getContainerData().getBlockCommitSequenceId() >= bcsId &&
          replica.getContainerState() ==
              ContainerProtos.ContainerDataProto.State.CLOSED &&
          !replica.getContainerData().isDrReplica();
    }, 500, 60_000);
  }

  static void waitForNormalHostReplicaInScm(
      MiniOzoneHAClusterImpl cluster, List<DatanodeDetails> hostDns,
      long containerID, long bcsId)
      throws TimeoutException, InterruptedException {
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      if (leader == null) {
        return false;
      }
      try {
        boolean normalHostReplica = leader.getContainerManager()
            .getContainerReplicas(ContainerID.valueOf(containerID)).stream()
            .anyMatch(replica -> hostDns.stream().anyMatch(hostDn ->
                hostDn.getID().equals(
                    replica.getDatanodeDetails().getID())) &&
                replica.getState() == ContainerReplicaProto.State.CLOSED &&
                replica.getSequenceId() >= bcsId);
        if (!normalHostReplica) {
          return false;
        }
        return cluster.getStorageContainerLocationClient()
            .getContainerWithPipeline(containerID).getPipeline().getNodes()
            .stream().anyMatch(node -> hostDns.stream().anyMatch(hostDn ->
                hostDn.getID().equals(node.getID())));
      } catch (IOException e) {
        return false;
      }
    }, 500, 60_000);
  }

  static String describeHostReplica(Container<?> hostReplica,
      long expectedBcsId) {
    if (hostReplica == null) {
      return "no host replica; expected BCSID >= " + expectedBcsId;
    }
    return "state=" + hostReplica.getContainerState() +
        ", bcsId=" +
        hostReplica.getContainerData().getBlockCommitSequenceId() +
        ", drReplica=" + hostReplica.getContainerData().isDrReplica() +
        ", expectedBcsId=" + expectedBcsId;
  }

  static String describeActiveDrReplicaState(
      MiniOzoneHAClusterImpl cluster, List<DatanodeDetails> sourceDns,
      long containerID, long expectedBcsId, Container<?> hostReplica)
      throws IOException {
    StringBuilder sourceState = new StringBuilder();
    for (DatanodeDetails sourceDn : sourceDns) {
      if (sourceState.length() > 0) {
        sourceState.append(", ");
      }
      Container<?> sourceReplica = dnContainer(cluster, sourceDn, containerID);
      if (sourceReplica == null) {
        sourceState.append(sourceDn.getUuidString()).append("=missing");
        continue;
      }
      KeyValueContainerData sourceData =
          ((KeyValueContainer)sourceReplica).getContainerData();
      sourceState.append(sourceDn.getUuidString())
          .append("={state=").append(sourceReplica.getContainerState())
          .append(", bcsId=").append(sourceData.getBlockCommitSequenceId())
          .append(", drEnabled=").append(sourceData.isDrEnabled())
          .append(", deltas=").append(countDRBlockDeltas(sourceData))
          .append('}');
    }

    StorageContainerManager leader = cluster.getScmLeader();
    String scmState = "no SCM leader";
    if (leader != null) {
      SCMDRReplicationManager manager = leader.getScmDRReplicationManager();
      SCMDRReplicationAssignment assignment = manager.getAssignment(containerID);
      SCMDRProgressCheckpoint checkpoint = manager.getProgressCheckpoint(containerID);
      SCMDRProgressState progress = getProgress(manager, containerID);
      scmState = "leader=" + leader.getSCMNodeId() +
          ", assignment=" + assignment +
          ", checkpoint=" + checkpoint +
          ", progress=" + progress;
    }
    return "source=[" + sourceState + "], host={" +
        describeHostReplica(hostReplica, expectedBcsId) + "}, " + scmState;
  }

  static long countDRBlockDeltas(KeyValueContainerData containerData)
      throws IOException {
    long count = 0;
    try (DBHandle db = BlockUtils.getDB(containerData,
        containerData.getVolume().getConf());
         BlockIterator<DRBlockDeltaRecord> iterator =
             db.getStore().getBlockDeltaIterator(containerData.getContainerID())) {
      while (iterator.hasNext()) {
        iterator.nextBlock();
        count++;
      }
    }
    return count;
  }

  static long minSourceBcsId(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    return sourceDns.stream()
        .map(dn -> dnContainer(cluster, dn, containerID))
        .peek(container -> assertThat(container).isNotNull())
        .mapToLong(container ->
            container.getContainerData().getBlockCommitSequenceId())
        .filter(bcsId -> bcsId > 0)
        .min()
        .orElse(0L);
  }

  static Container<?> dnContainer(MiniOzoneCluster cluster,
      DatanodeDetails dn, long containerID) {
    return cluster.getHddsDatanodes().stream()
        .filter(service -> service.getDatanodeDetails().getID()
            .equals(dn.getID()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("Missing datanode " + dn))
        .getDatanodeStateMachine()
        .getContainer()
        .getContainerSet()
        .getContainer(containerID);
  }

  void assertKeyContent(String keyName, byte[] expected)
      throws IOException {
    byte[] actual = new byte[expected.length];
    try (OzoneInputStream input = bucket.readKey(keyName)) {
      int offset = 0;
      while (offset < actual.length) {
        int bytesRead = input.read(actual, offset, actual.length - offset);
        assertThat(bytesRead).isGreaterThan(0);
        offset += bytesRead;
      }
      assertThat(input.read()).isEqualTo(-1);
    }
    assertThat(actual).isEqualTo(expected);
  }

  static void assertHostBlockDataMatchesSource(
      MiniOzoneCluster cluster, List<DatanodeDetails> sourceDns,
      Container<?> hostReplica, long containerID, List<Long> localIDs)
      throws IOException {
    Container<?> sourceReplica = sourceDns.stream()
        .map(sourceDn -> dnContainer(cluster, sourceDn, containerID))
        .filter(container -> container != null)
        .findFirst()
        .orElse(null);
    assertThat(sourceReplica).isInstanceOf(KeyValueContainer.class);
    assertThat(hostReplica).isInstanceOf(KeyValueContainer.class);

    KeyValueContainerData sourceData =
        ((KeyValueContainer)sourceReplica).getContainerData();
    KeyValueContainerData hostData =
        ((KeyValueContainer)hostReplica).getContainerData();
    assertThat(hostData.getBytesUsed()).isEqualTo(sourceData.getBytesUsed());
    assertThat(hostData.getBlockCount()).isEqualTo(sourceData.getBlockCount());

    try (DBHandle sourceDB = BlockUtils.getDB(sourceData,
        sourceData.getVolume().getConf());
         DBHandle hostDB = BlockUtils.getDB(hostData,
             hostData.getVolume().getConf())) {
      for (Long localID : localIDs) {
        BlockData sourceBlock = sourceDB.getStore().getBlockDataTable()
            .get(sourceData.getBlockKey(localID));
        BlockData hostBlock = hostDB.getStore().getBlockDataTable()
            .get(hostData.getBlockKey(localID));
        assertThat(sourceBlock).isNotNull();
        assertThat(hostBlock).isNotNull();
        assertThat(hostBlock.getProtoBufMessage())
            .isEqualTo(sourceBlock.getProtoBufMessage());
      }
    }
  }

  boolean readPipelineHasDrFallback(long containerID,
      List<DatanodeDetails> sourceDns) throws IOException {
    ContainerWithPipeline containerWithPipeline =
        cluster.getStorageContainerLocationClient()
            .getContainerWithPipeline(containerID);
    return containerWithPipeline.getPipeline()
        .getNodesInOrderWithDRFallback().size() ==
        sourceDns.size() + 1;
  }

  String describeReadPipelineState(long containerID,
      List<DatanodeDetails> sourceDns) throws IOException {
    ContainerWithPipeline containerWithPipeline =
        cluster.getStorageContainerLocationClient()
            .getContainerWithPipeline(containerID);
    List<DatanodeDetails> nodesInOrder =
        containerWithPipeline.getPipeline().getNodesInOrderWithDRFallback();
    return "pipelineNodes=" + nodesInOrder.size() +
        ", expected=" + (sourceDns.size() + 1);
  }

  void assertReadPipelineOrdersDrFallbackLast(long containerID,
      List<DatanodeDetails> sourceDns) throws IOException {
    ContainerWithPipeline containerWithPipeline =
        cluster.getStorageContainerLocationClient()
            .getContainerWithPipeline(containerID);
    List<DatanodeDetails> nodesInOrder =
        containerWithPipeline.getPipeline().getNodesInOrderWithDRFallback();
    assertThat(nodesInOrder).hasSize(sourceDns.size() + 1);
    assertThat(nodesInOrder.subList(0, sourceDns.size()))
        .containsExactlyElementsOf(sourceDns);
    assertThat(sourceDns).noneMatch(sourceDn ->
        sourceDn.getID().equals(nodesInOrder.get(sourceDns.size()).getID()));
  }

  boolean clientReadPipelineHasDrFallback(String keyName,
      List<DatanodeDetails> sourceDns) throws IOException {
    return clientReadPipelineNodes(keyName).size() == sourceDns.size() + 1;
  }

  void assertClientReadPipelineOrdersDrFallbackLast(String keyName,
      List<DatanodeDetails> sourceDns) throws IOException {
    List<DatanodeDetails> nodesInOrder = clientReadPipelineNodes(keyName);
    assertThat(nodesInOrder).hasSize(sourceDns.size() + 1);
    assertThat(nodesInOrder.subList(0, sourceDns.size()))
        .containsExactlyInAnyOrderElementsOf(sourceDns);
    assertThat(sourceDns).noneMatch(sourceDn ->
        sourceDn.getID().equals(nodesInOrder.get(sourceDns.size()).getID()));
  }

  List<DatanodeDetails> clientReadPipelineNodes(String keyName)
      throws IOException {
    // Force OM to refresh the container locations so that DR replicas added after the write become visible.
    List<OmKeyLocationInfo> keyLocations = client.getProxy()
        .getKeyInfo(bucket.getVolumeName(), bucket.getName(), keyName, true)
        .getLatestVersionLocations().getBlocksLatestVersionOnly();
    assertThat(keyLocations).hasSize(1);
    return keyLocations.get(0).getPipeline().getNodesInOrderWithDRFallback();
  }

  static void shutdownDatanodes(MiniOzoneCluster cluster,
      List<DatanodeDetails> datanodes) throws IOException {
    for (DatanodeDetails datanode : datanodes) {
      cluster.shutdownHddsDatanode(datanode);
    }
  }

  static List<DatanodeDetails> hostDatanodes(
      MiniOzoneHAClusterImpl cluster, List<DatanodeDetails> sourceDns) {
    List<DatanodeDetails> hostDns = new ArrayList<>();
    for (HddsDatanodeService service : cluster.getHddsDatanodes()) {
      DatanodeDetails datanode = service.getDatanodeDetails();
      if (datanode.getNetworkLocation().startsWith("/dc1/")) {
        hostDns.add(datanode);
      }
    }
    return hostDns;
  }

  static void restartDatanodes(MiniOzoneHAClusterImpl cluster,
      List<DatanodeDetails> datanodes) throws Exception {
    for (DatanodeDetails datanode : datanodes) {
      cluster.restartHddsDatanode(datanode, false);
      waitForDatanodeToBeHealthy(cluster, datanode, 60_000);
    }
  }

  static void waitForDatanodeOperationalState(
      MiniOzoneHAClusterImpl cluster, DatanodeDetails datanode,
      HddsProtos.NodeOperationalState state)
      throws TimeoutException, InterruptedException {
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      if (leader == null) {
        return false;
      }
      try {
        return leader.getScmNodeManager().getNodeStatus(datanode)
            .getOperationalState() == state;
      } catch (Exception e) {
        return false;
      }
    }, 100, 60_000);
  }

  static List<DatanodeDetails> uniqueDatanodes(
      Map<Long, List<DatanodeDetails>> datanodesByContainer) {
    List<DatanodeDetails> unique = new ArrayList<>();
    for (List<DatanodeDetails> datanodes : datanodesByContainer.values()) {
      for (DatanodeDetails datanode : datanodes) {
        if (unique.stream().noneMatch(existing -> existing.getID()
            .equals(datanode.getID()))) {
          unique.add(datanode);
        }
      }
    }
    return unique;
  }

  static void configureDRHostMap(MiniOzoneHAClusterImpl cluster)
      throws IOException {
    setDRHostMap(cluster, Collections.singletonMap("dc0", Collections.singletonList("dc1")));
  }

  static void clearDRHostMap(MiniOzoneHAClusterImpl cluster)
      throws IOException {
    setDRHostMap(cluster, Collections.emptyMap());
  }

  static void setDRHostMap(MiniOzoneHAClusterImpl cluster,
      Map<String, List<String>> hostMap) throws IOException {
    cluster.getStorageContainerLocationClient().handleDataCenterCommand(
        genSetHostMapCommand(hostMap));
  }

  static void waitForDatanodeToBeHealthy(MiniOzoneHAClusterImpl cluster,
      DatanodeDetails datanode, int timeoutInMs)
      throws TimeoutException, InterruptedException {
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      return leader != null && leader.getScmNodeManager()
          .getNodes(NodeStatus.inServiceHealthy()).contains(datanode);
    }, 100, timeoutInMs);
  }

  static boolean hasDRAssignmentAndProgressCheckpoint(
      MiniOzoneHAClusterImpl cluster, long containerID) {
    StorageContainerManager leader = cluster.getScmLeader();
    return leader != null &&
        hasLoadedDRAssignmentAndProgressCheckpoint(leader, containerID);
  }

  static void waitForFallbackCopyPending(
      MiniOzoneHAClusterImpl cluster, long containerID)
      throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        triggerHeartbeats(cluster);
        StorageContainerManager leader = cluster.getScmLeader();
        if (leader == null) {
          pendingState.set("no SCM leader");
          return false;
        }
        SCMDRReplicationAssignment assignment =
            leader.getScmDRReplicationManager().getAssignment(containerID);
        SCMDRProgressCheckpoint checkpoint = leader
            .getScmDRReplicationManager().getProgressCheckpoint(containerID);
        pendingState.set(describeFallbackState(assignment, checkpoint));
        return (checkpoint != null &&
            checkpoint.getStatus() ==
                SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED) ||
            (assignment != null && assignment.getState() ==
                SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING);
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("DR assignment did not reach fallback copy " +
          "pending for container " + containerID + ": " +
          pendingState.get(), e);
    }
  }

  private static void waitForOpenRatisThreePipeline(MiniOzoneHAClusterImpl cluster)
      throws TimeoutException, InterruptedException {
    RatisReplicationConfig replicationConfig = RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE);
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      return leader != null &&
          !leader.getPipelineManager().getPipelines(replicationConfig, Pipeline.PipelineState.OPEN).isEmpty();
    }, 1000, 60_000);
  }

  private static void replaceNonDrPipelines(MiniOzoneHAClusterImpl cluster)
      throws IOException, TimeoutException, InterruptedException {
    RatisReplicationConfig replicationConfig =
        RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE);
    StorageContainerManager initialLeader = cluster.getScmLeader();
    for (Pipeline pipeline : initialLeader.getPipelineManager().getPipelines(replicationConfig)) {
      if (!pipeline.isClosed() && !pipeline.isDrEnabled()) {
        initialLeader.getPipelineManager().closePipeline(pipeline.getId());
      }
    }
    initialLeader.getSCMServiceManager().notifyEventTriggered(Event.PRE_CHECK_COMPLETED);
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager currentLeader = cluster.getScmLeader();
      if (currentLeader == null) {
        return false;
      }
      return currentLeader.getPipelineManager().getPipelines(replicationConfig).stream()
          .anyMatch(pipeline -> pipeline.isDrEnabled() && pipeline.isOpen());
    }, 1000, 60_000);
  }

  static String describeFallbackState(
      SCMDRReplicationAssignment assignment, SCMDRProgressCheckpoint checkpoint) {
    String assignmentState = assignment == null ? "no assignment" :
        assignment.getState().name();
    String checkpointState = checkpoint == null ? "no checkpoint" :
        checkpoint.getStatus().name();
    return assignmentState + ", " + checkpointState;
  }

  static boolean hasLoadedDRAssignmentAndProgressCheckpoint(
      StorageContainerManager scm, long containerID) {
    return scm.getScmDRReplicationManager().getAssignment(containerID) != null &&
        scm.getScmDRReplicationManager().getProgressCheckpoint(containerID) != null;
  }

  static boolean hasLoadedDRStateOrPromotionCompleted(
      StorageContainerManager scm, MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    SCMDRReplicationManager manager = scm.getScmDRReplicationManager();
    SCMDRReplicationAssignment assignment = manager.getAssignment(containerID);
    SCMDRProgressCheckpoint checkpoint = manager.getProgressCheckpoint(containerID);
    return assignment != null && checkpoint != null ||
        assignment == null && checkpoint == null &&
            normalHostReplicaCount(cluster, sourceDns, containerID) > 0;
  }

  static void rollingRestartSCMs(MiniOzoneHAClusterImpl cluster,
      List<DatanodeDetails> sourceDns, long containerID)
      throws Exception {
    waitForSCMsCaughtUp(cluster);
    for (StorageContainerManager scm :
        new ArrayList<>(cluster.getStorageContainerManagersList())) {
      StorageContainerManager restarted =
          cluster.restartStorageContainerManager(scm, false);
      GenericTestUtils.waitFor(() -> !restarted.isInSafeMode(),
          1000, 120_000);
      cluster.getScmLeader(true);
      waitForSCMsCaughtUp(cluster);
      GenericTestUtils.waitFor(() ->
          hasLoadedDRStateOrPromotionCompleted(
              restarted, cluster, sourceDns, containerID),
          500, 60_000);
      triggerHeartbeats(cluster);
    }
  }

  static StorageContainerManager transferLeadershipToFollower(
      MiniOzoneHAClusterImpl cluster, StorageContainerManager oldLeader)
      throws Exception {
    StorageContainerManager newLeader = cluster.getStorageContainerManagersList()
        .stream()
        .filter(scm -> !scm.getSCMNodeId().equals(oldLeader.getSCMNodeId()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("No SCM follower found"));
    cluster.getStorageContainerLocationClient()
        .transferLeadership(newLeader.getScmId());
    GenericTestUtils.waitFor(newLeader::checkLeader, 1000, 60_000);
    waitForSCMsCaughtUp(cluster);
    return newLeader;
  }

  static void waitPastUnresponsiveTimeout(MiniOzoneCluster cluster)
      throws InterruptedException {
    SCMDRReplicationConfig drConfig =
        cluster.getConf().getObject(SCMDRReplicationConfig.class);
    Duration waitDuration = drConfig.getTargetUnresponsiveTimeout()
        .plus(drConfig.getReconciliationInterval());
    long deadline = System.nanoTime() + waitDuration.toNanos();
    long reconciliationIntervalNanos =
        drConfig.getReconciliationInterval().toNanos();
    do {
      triggerHeartbeats(cluster);
      long remaining = deadline - System.nanoTime();
      if (remaining > 0) {
        TimeUnit.NANOSECONDS.sleep(
            Math.min(reconciliationIntervalNanos, remaining));
      }
    } while (System.nanoTime() < deadline);
  }

  static void waitForSCMsCaughtUp(MiniOzoneHAClusterImpl cluster)
      throws TimeoutException, InterruptedException {
    GenericTestUtils.waitFor(() -> {
      StorageContainerManager leader = cluster.getScmLeader();
      if (leader == null) {
        return false;
      }
      long leaderIndex = leader.getScmHAManager().getRatisServer()
          .getSCMStateMachine().getLastAppliedTermIndex().getIndex();
      return cluster.getStorageContainerManagersList().stream()
          .allMatch(scm -> scm.getScmHAManager().getRatisServer()
              .getSCMStateMachine().getLastAppliedTermIndex().getIndex()
              >= leaderIndex);
    }, 1000, 60_000);
  }

  static void waitForDRStateCleanup(MiniOzoneHAClusterImpl cluster,
      List<DatanodeDetails> sourceDns, long containerID)
      throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        String pending = pendingDRStateCleanup(cluster, sourceDns,
            containerID);
        pendingState.set(pending);
        return pending == null;
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("DR state cleanup did not finish for " +
          "container " + containerID + ": " + pendingState.get(), e);
    }
  }

  static String pendingDRStateCleanup(MiniOzoneHAClusterImpl cluster,
      List<DatanodeDetails> sourceDns, long containerID) {
    try {
      triggerHeartbeats(cluster);
      String scmPending = pendingSCMDRStateCleanup(cluster, containerID);
      if (scmPending != null) {
        return scmPending;
      }
      return pendingSourceDeltaTablesCleanup(cluster, sourceDns, containerID);
    } catch (IOException e) {
      throw new AssertionError("Unable to verify DR state cleanup for " +
          "container " + containerID, e);
    }
  }

  static String pendingSCMDRStateCleanup(MiniOzoneHAClusterImpl cluster,
      long containerID) throws IOException {
    ContainerID key = ContainerID.valueOf(containerID);
    for (StorageContainerManager scm : cluster.getStorageContainerManagersList()) {
      SCMDRReplicationAssignment assignment = scm.getScmDRReplicationManager()
          .getAssignment(containerID);
      if (assignment != null) {
        return scm.getSCMNodeId() + " has in-memory assignment " +
            assignment.getState() + " epoch " + assignment.getAssignmentEpoch();
      }
      if (getProgress(scm.getScmDRReplicationManager(), containerID) != null) {
        return scm.getSCMNodeId() + " has in-memory progress";
      }
      if (scm.getScmDRReplicationManager()
          .getProgressCheckpoint(containerID) != null) {
        return scm.getSCMNodeId() + " has in-memory progress checkpoint";
      }
    }

    flushSCMTransactionBuffers(cluster);
    for (StorageContainerManager scm :
        cluster.getStorageContainerManagersList()) {
      Table<ContainerID, SCMDRReplicationAssignment> assignmentTable =
          SCMDBDefinition.DR_ASSIGNMENTS.getTable(
              scm.getScmMetadataStore().getStore());
      Table<ContainerID, ?> progressTable =
          SCMDBDefinition.DR_PROGRESS.getTable(
              scm.getScmMetadataStore().getStore());
      SCMDRReplicationAssignment dbAssignment = assignmentTable.get(key);
      if (dbAssignment != null) {
        return scm.getSCMNodeId() + " has DB assignment " +
            dbAssignment.getState() + " epoch " +
            dbAssignment.getAssignmentEpoch();
      }
      if (progressTable.get(key) != null) {
        return scm.getSCMNodeId() + " has DB progress checkpoint";
      }
    }
    return null;
  }

  static void deleteSourceDeltaTables(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) throws IOException {
    for (DatanodeDetails sourceDn : sourceDns) {
      Container<?> container = dnContainer(cluster, sourceDn, containerID);
      if (container == null) {
        continue;
      }
      if (!(container instanceof KeyValueContainer)) {
        throw new AssertionError(sourceDn.getUuidString() +
            " has non-keyvalue container");
      }
      KeyValueContainerData containerData =
          ((KeyValueContainer)container).getContainerData();
      try (DBHandle db = BlockUtils.getDB(containerData,
          containerData.getVolume().getConf())) {
        if (!DRBlockDeltaCleaner.deleteAll(db, containerData)) {
          throw new AssertionError(sourceDn.getUuidString() +
              " has no DR block deltas to clean");
        }
      }
    }
  }

  static void waitForFullBlockDelta(
      MiniOzoneCluster cluster, List<DatanodeDetails> sourceDns,
      long containerID) throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          String pending = pendingFullBlockDelta(cluster, sourceDns,
              containerID);
          pendingState.set(pending);
          return pending == null;
        } catch (IOException e) {
          throw new AssertionError("Unable to inspect source DR block deltas " +
              "for container " + containerID, e);
        }
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Client write did not generate a full block " +
          "DR delta in container " + containerID + ": " +
          pendingState.get(), e);
    }
  }

  static void waitForFullBlockDeltaWhileContainerOpen(
      MiniOzoneHAClusterImpl cluster, List<DatanodeDetails> sourceDns,
      long containerID)
      throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          if (!isContainerOpen(cluster, containerID)) {
            return true;
          }
          String pending = pendingFullBlockDelta(cluster, sourceDns,
              containerID);
          pendingState.set(pending);
          return pending == null;
        } catch (IOException e) {
          throw new AssertionError("Unable to inspect source DR block deltas " +
              "for container " + containerID, e);
        }
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Open container " + containerID +
          " did not generate a full block DR delta: " + pendingState.get(),
          e);
    }
  }

  static void closeContainerIfOpen(MiniOzoneHAClusterImpl cluster,
      long containerID) throws IOException {
    if (!isContainerOpen(cluster, containerID)) {
      return;
    }
    try {
      cluster.getStorageContainerLocationClient().closeContainer(containerID);
    } catch (IOException e) {
      // The pipeline scrubber may close it between the state check and RPC.
      if (isContainerOpen(cluster, containerID)) {
        throw e;
      }
    }
  }

  private static boolean isContainerOpen(MiniOzoneHAClusterImpl cluster,
      long containerID) throws IOException {
    return cluster.getScmLeader().getContainerManager()
        .getContainer(ContainerID.valueOf(containerID)).getState() ==
        HddsProtos.LifeCycleState.OPEN;
  }

  static void waitForLocalIDsInSourceDeltas(
      MiniOzoneCluster cluster, List<DatanodeDetails> sourceDns,
      long containerID, int expectedLocalIDs)
      throws TimeoutException, InterruptedException {
    AtomicReference<String> pendingState = new AtomicReference<>();
    try {
      GenericTestUtils.waitFor(() -> {
        try {
          String pending = pendingLocalIDsInSourceDeltas(cluster,
              sourceDns, containerID, expectedLocalIDs);
          pendingState.set(pending);
          return pending == null;
        } catch (IOException e) {
          throw new AssertionError("Unable to inspect source DR block deltas " +
              "for container " + containerID, e);
        }
      }, 500, 60_000);
    } catch (TimeoutException e) {
      throw new AssertionError("Client write did not generate " +
          expectedLocalIDs + " DR block local IDs in container " +
          containerID + ": " + pendingState.get(), e);
    }
  }

  static String pendingLocalIDsInSourceDeltas(
      MiniOzoneCluster cluster, List<DatanodeDetails> sourceDns,
      long containerID, int expectedLocalIDs) throws IOException {
    for (DatanodeDetails sourceDn : sourceDns) {
      Container<?> container = dnContainer(cluster, sourceDn, containerID);
      if (container == null) {
        return sourceDn.getUuidString() + " has no source replica";
      }
      if (!(container instanceof KeyValueContainer)) {
        return sourceDn.getUuidString() + " has non-keyvalue container";
      }
      KeyValueContainerData containerData =
          ((KeyValueContainer)container).getContainerData();
      Map<Long, Integer> fullBlockDeltasByLocalID = new HashMap<>();
      try (DBHandle db = BlockUtils.getDB(containerData,
          containerData.getVolume().getConf());
           BlockIterator<DRBlockDeltaRecord> iterator =
               db.getStore().getBlockDeltaIterator(containerID)) {
        while (iterator.hasNext()) {
          DRBlockDeltaRecord record = iterator.nextBlock();
          fullBlockDeltasByLocalID.merge(record.getLocalID(), 1,
              Integer::sum);
        }
      }
      if (fullBlockDeltasByLocalID.size() < expectedLocalIDs) {
        return sourceDn.getUuidString() + " has DR block delta counts " +
            fullBlockDeltasByLocalID;
      }
    }
    return null;
  }

  static byte[] fixedLengthData(int length) {
    byte[] data = new byte[length];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte)('a' + (i % 26));
    }
    return data;
  }

  static String pendingFullBlockDelta(
      MiniOzoneCluster cluster, List<DatanodeDetails> sourceDns,
      long containerID) throws IOException {
    for (DatanodeDetails sourceDn : sourceDns) {
      Container<?> container = dnContainer(cluster, sourceDn, containerID);
      if (container == null) {
        return sourceDn.getUuidString() + " has no source replica";
      }
      if (!(container instanceof KeyValueContainer)) {
        return sourceDn.getUuidString() + " has non-keyvalue container";
      }
      KeyValueContainerData containerData =
          ((KeyValueContainer)container).getContainerData();
      Map<Long, Integer> fullBlockDeltasByLocalID = new HashMap<>();
      try (DBHandle db = BlockUtils.getDB(containerData,
          containerData.getVolume().getConf());
           BlockIterator<DRBlockDeltaRecord> iterator =
               db.getStore().getBlockDeltaIterator(containerID)) {
        while (iterator.hasNext()) {
          DRBlockDeltaRecord record = iterator.nextBlock();
          fullBlockDeltasByLocalID.merge(record.getLocalID(), 1,
              Integer::sum);
        }
      }
      if (fullBlockDeltasByLocalID.isEmpty()) {
        return sourceDn.getUuidString() + " has no full block DR deltas";
      }
    }
    return null;
  }

  static String pendingSourceDeltaTablesCleanup(MiniOzoneCluster cluster,
      List<DatanodeDetails> sourceDns, long containerID) throws IOException {
    for (DatanodeDetails sourceDn : sourceDns) {
      Container<?> container = dnContainer(cluster, sourceDn, containerID);
      if (container == null) {
        continue;
      }
      if (!(container instanceof KeyValueContainer)) {
        return sourceDn.getUuidString() + " has non-keyvalue container";
      }
      KeyValueContainerData containerData = ((KeyValueContainer)container).getContainerData();
      try (DBHandle db = BlockUtils.getDB(containerData, containerData.getVolume().getConf());
           BlockIterator<DRBlockDeltaRecord> iterator = db.getStore().getBlockDeltaIterator(containerID)) {
        if (iterator.hasNext()) {
          return sourceDn.getUuidString() + " still has DR block deltas";
        }
      }
    }
    return null;
  }

  static void flushSCMTransactionBuffers(
      MiniOzoneHAClusterImpl cluster) throws IOException {
    for (StorageContainerManager scm :
        cluster.getStorageContainerManagersList()) {
      scm.getScmHAManager().asSCMHADBTransactionBuffer().flush();
    }
  }

  static void triggerHeartbeats(MiniOzoneCluster cluster) {
    for (HddsDatanodeService datanode : cluster.getHddsDatanodes()) {
      datanode.getDatanodeStateMachine().triggerHeartbeat();
    }
  }

}
