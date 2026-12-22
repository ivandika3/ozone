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

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ByteString;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.HDDSVersion;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeID;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.SCMDRReplicationConfigurationProto;
import org.apache.hadoop.hdds.protocol.proto.SCMDRProtocol;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.ContainerReplicaProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerDatanodeProtocolProtos.DRContainerReplicationReportProto;
import org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.ContainerManager;
import org.apache.hadoop.hdds.scm.container.ContainerNotFoundException;
import org.apache.hadoop.hdds.scm.container.ContainerReplica;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationAssignment.State;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDataRecovery;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaOp;
import org.apache.hadoop.hdds.scm.container.replication.ContainerReplicaPendingOps;
import org.apache.hadoop.hdds.scm.container.replication.health.EmptyContainerHandler;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.StatefulService;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceDefinition;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceStateManager;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.DatanodeInfo;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.node.states.NodeNotFoundException;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.apache.hadoop.hdds.utils.db.Table;
import org.apache.hadoop.ozone.common.statemachine.InvalidStateTransitionException;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupSourceDeltasCommand;
import org.apache.hadoop.ozone.protocol.commands.DRCleanupStaleTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRPromoteTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.apache.hadoop.ozone.protocol.commands.DRValidateTargetContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.ReplicateContainerCommand;
import org.apache.hadoop.ozone.protocol.commands.SCMCommand;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tracks SCM-side DR stream progress and RPO state.
 *
 * <p>Concurrency model: SCM invokes this manager from several paths: container
 * reports, DR progress reports, open-container allocation, and the background
 * reconciliation thread. These paths may run concurrently. The manager does
 * not use a local lock around calls to {@link SCMDRStateManager}
 * methods annotated with
 * {@link org.apache.hadoop.hdds.scm.metadata.Replicate}. Such calls are
 * submitted to Ratis and applied later on the StateMachineUpdater thread; a
 * caller-side lock held across the submit path can deadlock if the applied
 * method needs the same lock, and an applied replicated method must not call
 * another replicated method.
 *
 * <p>Durable DR assignment and checkpoint ordering is therefore owned by
 * Ratis and by {@link SCMDRStateManagerImpl}'s synchronized methods.
 * Volatile observations such as latest progress reports, DR replica
 * reports, and action retry timestamps are stored as SCM-local hints:
 * duplicate commands may be reissued, but assignment epoch checks and
 * datanode-side command handling fence stale work.
 */
public class SCMDRReplicationManager extends StatefulService<SCMDRReplicationConfigurationProto> {
  public static final Logger LOG =
      LoggerFactory.getLogger(SCMDRReplicationManager.class);
  public static final int MAX_DR_ADMIN_RESULT_LIMIT = 1000;
  public static final StatefulServiceDefinition<SCMDRReplicationConfigurationProto> SERVICE_DEFINITION =
      new StatefulServiceDefinition<>(SCMDRReplicationManager.class.getSimpleName(),
          SCMDRReplicationConfigurationProto.parser());

  private final SCMDRReplicationConfig config;
  private final SCMDRPlacementPolicy placementPolicy;
  private final CommandSink commandSink;
  private final SCMDRMetrics metrics;
  private final SCMDRStateManager stateManager;
  private final EpochProvider epochProvider;
  private final SCMContext scmContext;
  private final NodeManager nodeManager;
  private final ContainerManager containerManager;
  private final ContainerReplicaPendingOps containerReplicaPendingOps;
  private final SCMDRStaleReplicaCleanupHandler staleReplicaCleanupHandler;
  private final Clock clock;
  private final ContainerActionTimers containerActionTimers =
      new ContainerActionTimers();
  private final Map<ContainerID, Map<DatanodeID, TargetAllocation>> targetAllocations =
      new HashMap<>();
  private final Map<ContainerID, Long> targetAllocationsToRestore = new HashMap<>();
  private final long scmContainerSize;
  private volatile boolean drEnabled;
  private volatile boolean drConfigurationLoaded;

  // States to check whether to reissue assignments (i.e. after safemode, leader change)
  private volatile boolean persistedAssignmentsReissuePending;
  private volatile boolean persistedAssignmentsReissued;

  /**
   * The reason why the admin workflow of a datanode waits for DR.
   */
  public enum DatanodeAdminDRReason {
    ACTIVE_DR_REPLICATION,
    SOURCE_NOT_CLOSED,
    NO_ALTERNATE_SOURCE
  }

  /**
   * The DR status for decommissioning and maintenance process.
   */
  public static final class DatanodeAdminDRStatus {
    private final Map<DatanodeAdminDRReason, Integer> reasonCounts;
    private final List<ContainerID> waitingContainers;

    private DatanodeAdminDRStatus(
        Map<DatanodeAdminDRReason, Integer> reasonCounts,
        List<ContainerID> waitingContainers) {
      this.reasonCounts = Collections.unmodifiableMap(
          new EnumMap<>(reasonCounts));
      this.waitingContainers = Collections.unmodifiableList(
          new ArrayList<>(waitingContainers));
    }

    public static DatanodeAdminDRStatus allowed() {
      return new DatanodeAdminDRStatus(
          new EnumMap<>(DatanodeAdminDRReason.class), Collections.emptyList());
    }

    public boolean isAllowed() {
      return waitingContainers.isEmpty();
    }

    public int getWaitingCount() {
      return waitingContainers.size();
    }

    public Map<DatanodeAdminDRReason, Integer> getReasonCounts() {
      return reasonCounts;
    }

    public List<ContainerID> getWaitingContainers() {
      return waitingContainers;
    }

    /**
     * Builder of {@link DatanodeAdminDRStatus}.
     */
    public static final class Builder {
      private final Map<DatanodeAdminDRReason, Integer> reasonCounts =
          new EnumMap<>(DatanodeAdminDRReason.class);
      private final List<ContainerID> waitingContainers = new ArrayList<>();

      public Builder add(ContainerID containerID, DatanodeAdminDRReason reason) {
        waitingContainers.add(containerID);
        reasonCounts.compute(reason, (k, count) -> count == null ? 1 : count + 1);
        return this;
      }

      public DatanodeAdminDRStatus build() {
        return new DatanodeAdminDRStatus(reasonCounts, waitingContainers);
      }
    }
  }

  /**
   * SCMService related variables. After leaving safe mode,
   * SCMDRReplicationManager needs to wait for a while before really take effect.
   */
  private volatile boolean running;
  private final Lock serviceLock = new ReentrantLock();
  private ServiceStatus serviceStatus = ServiceStatus.PAUSING;
  private final long waitTimeInMillis;
  private long lastTimeToBeReadyInMillis = 0;

  /**
   * Background reconciliation thread to reconcile assignments.
   */
  private Thread reconciliationThread;

  @VisibleForTesting
  @SuppressWarnings("checkstyle:ParameterNumber")
  public SCMDRReplicationManager(final SCMDRReplicationConfig config,
      final SCMDRPlacementPolicy placementPolicy, final CommandSink commandSink,
      final SCMDRMetrics metrics, final SCMDRStateManager stateManager,
      final EpochProvider epochProvider, final SCMContext scmContext, final Clock clock,
      final NodeManager nodeManager, final ContainerManager containerManager,
      final ContainerReplicaPendingOps containerReplicaPendingOps,
      long scmContainerSize) throws IOException {
    this(config, placementPolicy, commandSink, metrics, stateManager,
        epochProvider, scmContext, clock, nodeManager, containerManager,
        containerReplicaPendingOps, scmContainerSize, inMemoryStatefulServiceStateManager());
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  public SCMDRReplicationManager(final SCMDRReplicationConfig config,
      final SCMDRPlacementPolicy placementPolicy, final CommandSink commandSink,
      final SCMDRMetrics metrics, final SCMDRStateManager stateManager,
      final EpochProvider epochProvider, final SCMContext scmContext, final Clock clock,
      final NodeManager nodeManager, final ContainerManager containerManager,
      final ContainerReplicaPendingOps containerReplicaPendingOps, long scmContainerSize,
      final StatefulServiceStateManager statefulServiceStateManager)
      throws IOException {
    super(Objects.requireNonNull(statefulServiceStateManager,
        "statefulServiceStateManager"), SERVICE_DEFINITION);
    this.config = Objects.requireNonNull(config, "config");
    this.waitTimeInMillis = config.getWaitAfterSafeModeExit().toMillis();
    this.placementPolicy = Objects.requireNonNull(placementPolicy,
        "placementPolicy");
    this.commandSink = Objects.requireNonNull(commandSink, "commandSink");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    this.stateManager = Objects.requireNonNull(stateManager, "stateManager");
    this.epochProvider = Objects.requireNonNull(epochProvider,
        "epochProvider");
    this.scmContext = Objects.requireNonNull(scmContext, "scmContext");
    this.clock = Objects.requireNonNull(clock, "clock");

    this.scmContainerSize = scmContainerSize;
    this.nodeManager = Objects.requireNonNull(nodeManager, "nodeManager");
    this.containerManager = Objects.requireNonNull(containerManager,
        "containerManager");
    this.containerReplicaPendingOps = Objects.requireNonNull(containerReplicaPendingOps, "containerReplicaPendingOps");
    this.staleReplicaCleanupHandler = new SCMDRStaleReplicaCleanupHandler(
        config, this.stateManager, nodeManager, commandSink);
    loadDrConfigurationForInitialization();
  }

  private static StatefulServiceStateManager inMemoryStatefulServiceStateManager() {
    return new StatefulServiceStateManager() {
      private final Map<String, ByteString> configurations =
          new ConcurrentHashMap<>();

      @Override
      public void saveConfiguration(String serviceName, ByteString bytes) {
        configurations.put(serviceName, bytes);
      }

      @Override
      public ByteString readConfiguration(String serviceName) {
        return configurations.get(serviceName);
      }

      @Override
      public void deleteConfiguration(String serviceName) {
        configurations.remove(serviceName);
      }

      @Override
      public void reinitialize(Table<String, ByteString> statefulServiceConfig) {
        configurations.clear();
      }
    };
  }

  public boolean isEnabled() {
    return drEnabled;
  }

  public synchronized void setDrEnabled(boolean enabled)
      throws IOException {
    if (enabled) {
      validatePlacementPolicy();
    }
    saveConfiguration(SCMDRReplicationConfigurationProto.newBuilder()
        .setEnabled(enabled)
        .build());
    drEnabled = enabled;
    drConfigurationLoaded = true;
    updateServiceStatus();
  }

  private void loadDrConfigurationForInitialization() throws IOException {
    SCMDRReplicationConfigurationProto persisted =
        readConfiguration();
    applyDrConfiguration(persisted);
    drConfigurationLoaded = true;
  }

  private boolean loadDrConfiguration() {
    try {
      SCMDRReplicationConfigurationProto persisted =
          readConfiguration();
      applyDrConfiguration(persisted);
      drConfigurationLoaded = true;
    } catch (IOException e) {
      LOG.warn("Could not reload persisted DR configuration. DR remains " +
          "paused with last known enabled state {}.", drEnabled, e);
      drConfigurationLoaded = false;
    }
    return drConfigurationLoaded;
  }

  private void applyDrConfiguration(
      SCMDRReplicationConfigurationProto persisted) throws SCMException {
    boolean enabled = persisted != null && persisted.getEnabled();
    if (enabled) {
      validatePlacementPolicy();
    }
    drEnabled = enabled;
  }

  boolean shouldReissueAssignments() {
    return persistedAssignmentsReissuePending && !persistedAssignmentsReissued;
  }

  void disableAssignmentsReissue() {
    this.persistedAssignmentsReissuePending = false;
    this.persistedAssignmentsReissued = true;
  }

  void pauseAssignmentsReissue() {
    this.persistedAssignmentsReissuePending = false;
    this.persistedAssignmentsReissued = false;
  }

  void resumeAssignmentsReissue() {
    if (!persistedAssignmentsReissued) {
      persistedAssignmentsReissuePending = true;
    }
  }

  /**
   * Reloads the DR state manager with the current SCM DB tables after SCM HA
   * installs a checkpoint.
   */
  public synchronized void reinitialize(
      Table<ContainerID, SCMDRReplicationAssignment> assignmentTable,
      Table<ContainerID, SCMDRProgressCheckpoint> progressTable,
      Table<String, SCMDRStaleReplicaCleanup> staleReplicaCleanupTable)
      throws IOException {
    stateManager.reinitialize(assignmentTable, progressTable,
        staleReplicaCleanupTable);
  }

  @Override
  public void notifyStatusChanged() {
    loadDrConfiguration();
    updateServiceStatus();
  }

  private void updateServiceStatus() {
    if (!drConfigurationLoaded || !isEnabled()) {
      stop();
      // Reservation paths take targetAllocations before serviceLock.
      synchronized (targetAllocations) {
        serviceLock.lock();
        try {
          pauseAssignmentsReissue();
          serviceStatus = ServiceStatus.PAUSING;
          containerActionTimers.clear();
        } finally {
          serviceLock.unlock();
        }
        removeTargetAllocations();
      }
      clearReplicationMetrics();
      return;
    }
    boolean serviceReady;
    // Keep the status transition and reservation replay atomic with allocation.
    synchronized (targetAllocations) {
      boolean becameReady = false;
      serviceLock.lock();
      try {
        if (scmContext.isLeaderReady() && !scmContext.isInSafeMode()) {
          if (serviceStatus != ServiceStatus.RUNNING) {
            LOG.info("Service {} transitions to RUNNING.", getServiceName());
            lastTimeToBeReadyInMillis = clock.millis();
            containerActionTimers.clear();
            serviceStatus = ServiceStatus.RUNNING;
            resumeAssignmentsReissue();
            becameReady = true;
          }
        } else {
          pauseAssignmentsReissue();
          serviceStatus = ServiceStatus.PAUSING;
          containerActionTimers.clear();
        }
        serviceReady = serviceStatus == ServiceStatus.RUNNING;
      } finally {
        serviceLock.unlock();
      }
      if (becameReady) {
        for (SCMDRReplicationAssignment assignment : stateManager.getAssignments()) {
          if (assignment.getState().isOpenOrClosedCatchingUp() ||
              assignment.getState() == State.FALLBACK_COPY_PENDING) {
            restoreTargetAllocation(assignment);
          }
        }
      } else if (!serviceReady) {
        removeTargetAllocations();
      }
    }
    if (serviceReady) {
      start();
    } else {
      stop();
      clearReplicationMetrics();
    }
    publishServiceStatus();
  }

  @Override
  public boolean shouldRun() {
    serviceLock.lock();
    try {
      // If safe mode is off, then this SCMService starts to run with a delay.
      return drConfigurationLoaded && isEnabled() &&
          serviceStatus == ServiceStatus.RUNNING &&
          clock.millis() - lastTimeToBeReadyInMillis >= waitTimeInMillis;
    } finally {
      serviceLock.unlock();
    }
  }

  private boolean isServiceReady() {
    serviceLock.lock();
    try {
      return serviceStatus == ServiceStatus.RUNNING;
    } finally {
      serviceLock.unlock();
    }
  }

  @Override
  public synchronized void start() {
    if (!isEnabled()) {
      LOG.info("{} is not started since DR is disabled", getServiceName());
      return;
    }
    if (!isServiceReady()) {
      LOG.info("{} is not started since SCM is not ready to run it",
          getServiceName());
      return;
    }

    if (!isRunning()) {
      LOG.info("Starting {}", getServiceName());
      running = true;
      reconciliationThread = new Thread(this::run);
      String prefix = scmContext.threadNamePrefix();
      reconciliationThread.setName(prefix + getServiceName());
      reconciliationThread.setDaemon(true);
      reconciliationThread.start();
    } else {
      LOG.info("{} is already running.", getServiceName());
    }
  }

  /**
   * Returns true if the Reconciliation Thread is running.
   *
   * @return true if running, false otherwise.
   */
  public boolean isRunning() {
    if (!running) {
      synchronized (this) {
        return reconciliationThread != null
            && reconciliationThread.isAlive();
      }
    }
    return true;
  }

  @Override
  public synchronized void stop() {
    if (running) {
      LOG.info("Stopping {}", getServiceName());
      running = false;
      if (reconciliationThread != null) {
        reconciliationThread.interrupt();
      }
    } else {
      LOG.info("{} is not running.", getServiceName());
    }
  }

  /**
   * Reconciliation thread runnable. This wakes up at configured interval and
   * start the DR assignments reconciliation .
   */
  private void run() {
    try {
      while (running) {
        reconcileAssignments(clock.millis());
        Thread.sleep(config.getReconciliationInterval().toMillis());
      }
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        LOG.info("{} is interrupted", getServiceName());
        Thread.currentThread().interrupt();
      } else {
        LOG.error("Exception in {}", getServiceName(), t);
      }
    }
  }

  private void validatePlacementPolicy() throws SCMException {
    if (!placementPolicy.supportDR()) {
      throw new SCMException("DR replication requires a container placement " +
          "policy that supports DR. Configure ozone.scm.container.placement.impl " +
          "to " + SCMContainerPlacementDataRecovery.class.getName() + ".",
          SCMException.ResultCodes.FAILED_TO_INIT_CONTAINER_PLACEMENT_POLICY);
    }
  }

  /**
   * Allocates one OPEN DR assignment for an active RATIS/THREE source
   * container using the current write pipeline and SCM node view.
   *
   * This method is intentionally idempotent because callers may invoke it from
   * hot allocation paths such as block allocation. If an OPEN assignment already
   * exists for the container, it returns that assignment immediately without running
   * placement or sending new SCM commands. Placement is consulted only when a
   * new assignment must be created.
   *
   * @param container container requiring replication.
   * @param pipeline current source write pipeline
   * @return existing or newly-created OPEN assignment, or null when DR is disabled
   *     or the pipeline is not DR-eligible
   */
  public SCMDRReplicationAssignment allocateOpenContainerAssignment(
      ContainerInfo container, Pipeline pipeline) {
    if (!isEnabled() || !container.isDrEnabled() || !shouldRun()) {
      return null;
    }

    if (pipeline.getType() != HddsProtos.ReplicationType.RATIS ||
        ReplicationConfig.getLegacyFactor(pipeline.getReplicationConfig()) !=
            HddsProtos.ReplicationFactor.THREE) {
      return null;
    }

    // If there is already an assignment (regardless of the state),
    // we simply return and don't create any new assignment
    SCMDRReplicationAssignment existing = getAssignment(container.getContainerID());
    if (existing != null) {
      return existing;
    }

    List<DatanodeDetails> sourceDns = pipeline.getNodes();
    List<DatanodeDetails> candidateTargets =
        this.nodeManager.getNodes(NodeStatus.inServiceHealthy()).stream()
            .filter(dn -> sourceDns.stream().noneMatch(source ->
                source.getID().equals(dn.getID())))
            .collect(Collectors.toList());

    // source BCSID is 0 since this a new assignment
    // dataSize is set to SCM container size since the current OPEN container might not be final yet
    // metadataSize is excluded (default to 0) since DR replication does not need Ratis log directory
    return allocateOpenContainerAssignment(container.getContainerID(), sourceDns, candidateTargets,
        0L, scmContainerSize);
  }

  @VisibleForTesting
  public SCMDRReplicationAssignment allocateOpenContainerAssignment(long containerID,
      List<DatanodeDetails> sourceDns, List<DatanodeDetails> candidateTargets,
      long sourceBlockCommitSequenceId, long dataSizeRequired) {
    long actionTimerGeneration = containerActionTimers.generation();
    if (!shouldRun()) {
      return null;
    }

    if (sourceDns.isEmpty()) {
      return null;
    }

    SCMDRReplicationAssignment existing = getAssignment(containerID);
    if (existing != null) {
      return existing;
    }

    // TODO(DR): If SCM cannot find the DR targets, we might keep invoking this slow path
    //  which can affect write performance
    SCMDRPlacementPolicy.Result placement =
        placementPolicy.chooseTarget(sourceDns, candidateTargets, dataSizeRequired);
    if (!placement.isSuccess()) {
      LOG.warn("Unable to find a target host replica for container {}, reason: {}", containerID,
          placement.getReason());
      return null;
    }

    existing = getAssignment(containerID);
    if (existing != null) {
      return existing;
    }
    SCMDRProgressState progress = getProgress(containerID);
    long nextEpoch = nextAssignmentEpoch(containerID, null, progress);
    if (nextEpoch <= 0) {
      return null;
    }
    long now = System.currentTimeMillis();
    SCMDRReplicationAssignment assignment = new SCMDRReplicationAssignment.Builder()
        .setContainerID(containerID)
        .setAssignmentEpoch(nextEpoch)
        .setSourceDns(sourceDns)
        .setTargetDn(placement.getTarget())
        .setSourceDataCenter(placement.getSourceDataCenter())
        .setTargetDataCenter(placement.getTargetDataCenter())
        .setSourceBlockCommitSequenceId(sourceBlockCommitSequenceId)
        .setState(State.OPEN)
        .setCreatedTime(now)
        .setStateEnterTime(now)
        .setPreviousState(State.OPEN)
        .setPreviousStateEnterTime(now)
        .setUpdatedTime(now)
        .build();
    if (!recordTargetAllocation(assignment, true)) {
      return null;
    }
    SCMDRReplicationAssignment stored = persistAssignmentIfAbsent(assignment);
    if (stored == null) {
      stored = getAssignment(containerID);
      if (stored == null || stored.getAssignmentEpoch() != nextEpoch ||
          !stored.getTargetDn().getID().equals(placement.getTarget().getID())) {
        removeTargetAllocation(assignment);
      }
      return stored;
    }
    if (stored.getAssignmentEpoch() != nextEpoch ||
        !stored.getTargetDn().getID().equals(
            placement.getTarget().getID())) {
      removeTargetAllocation(assignment);
      return null;
    }
    LOG.debug("Created DR assignment for container {} epoch {} from {} to {} " +
            "with source BCSID {}",
        containerID, nextEpoch, placement.getSourceDataCenter(),
        placement.getTargetDataCenter(), sourceBlockCommitSequenceId);
    sendStartTargetContainerReplicationCommand(assignment, now,
        actionTimerGeneration);
    return assignment;
  }

  private boolean recordTargetAllocation(
      SCMDRReplicationAssignment assignment, boolean checkSpace) {
    ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
    synchronized (targetAllocations) {
      if (!drConfigurationLoaded || !isEnabled() ||
          (checkSpace ? !shouldRun() : !isServiceReady())) {
        return false;
      }
      DatanodeInfo target = nodeManager.getNode(
          assignment.getTargetDn().getID());
      if (target == null) {
        LOG.warn("Unable to record pending allocation for DR container {} " +
                "because target DN {} is not registered",
            assignment.getContainerID(), assignment.getTargetDn());
        return false;
      }
      Map<DatanodeID, TargetAllocation> recorded = targetAllocations.get(containerID);
      TargetAllocation existing = recorded == null ? null : recorded.get(target.getID());
      if (existing != null && (checkSpace || existing.assignmentEpoch >= assignment.getAssignmentEpoch())) {
        return !checkSpace && existing.assignmentEpoch == assignment.getAssignmentEpoch();
      }
      if (checkSpace) {
        if (!nodeManager.checkSpaceAndRecordAllocation(target, containerID)) {
          return false;
        }
      } else {
        nodeManager.recordAllocationForDatanode(target, containerID);
      }
      targetAllocations.computeIfAbsent(containerID, ignored -> new HashMap<>())
          .put(target.getID(), new TargetAllocation(assignment.getAssignmentEpoch(), target));
      return true;
    }
  }

  private void restoreTargetAllocation(SCMDRReplicationAssignment assignment) {
    ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
    synchronized (targetAllocations) {
      if (isMatchingDrReplicaTargetReport(assignment,
          stateManager.getDrReplicaReport(containerID, assignment.getTargetDn()))) {
        removeTargetAllocation(assignment);
        return;
      }
      if (recordTargetAllocation(assignment, false)) {
        targetAllocationsToRestore.remove(containerID, assignment.getAssignmentEpoch());
      } else {
        targetAllocationsToRestore.merge(containerID, assignment.getAssignmentEpoch(), Math::max);
      }
    }
  }

  private void removeTargetAllocation(
      SCMDRReplicationAssignment assignment) {
    ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
    synchronized (targetAllocations) {
      targetAllocationsToRestore.remove(containerID, assignment.getAssignmentEpoch());
      Map<DatanodeID, TargetAllocation> recorded = targetAllocations.get(containerID);
      DatanodeID targetID = assignment.getTargetDn().getID();
      TargetAllocation allocation = recorded == null ? null : recorded.get(targetID);
      if (allocation == null || allocation.assignmentEpoch != assignment.getAssignmentEpoch()) {
        return;
      }
      nodeManager.removePendingAllocationForDatanode(allocation.datanode, containerID);
      recorded.remove(targetID);
      if (recorded.isEmpty()) {
        targetAllocations.remove(containerID);
      }
    }
  }

  private void removeTargetAllocations() {
    synchronized (targetAllocations) {
      targetAllocations.forEach((containerID, targets) ->
          targets.values().forEach(target ->
              nodeManager.removePendingAllocationForDatanode(target.datanode, containerID)));
      targetAllocations.clear();
      targetAllocationsToRestore.clear();
    }
  }

  private static final class TargetAllocation {
    private final long assignmentEpoch;
    private final DatanodeInfo datanode;

    private TargetAllocation(long assignmentEpoch, DatanodeInfo datanode) {
      this.assignmentEpoch = assignmentEpoch;
      this.datanode = datanode;
    }
  }

  private long nextAssignmentEpoch(long containerID,
      SCMDRReplicationAssignment existing, SCMDRProgressState progress) {
    try {
      long providerEpoch = epochProvider.nextEpoch();
      long previousEpoch = Math.max(existing == null ? 0L :
              existing.getAssignmentEpoch(),
          progress == null ? 0L : progress.getAssignmentEpoch());
      return Math.max(providerEpoch, previousEpoch + 1);
    } catch (IOException e) {
      LOG.warn("Unable to allocate DR assignment epoch for container {}",
          containerID, e);
      return -1L;
    }
  }

  /**
   * Accepts the latest DR progress report from the assigned target datanode.
   *
   * <p>The production path passes the reporting datanode from the heartbeat so
   * SCM can fence old or abandoned targets before updating volatile progress,
   * writing durable checkpoints, or advancing the assignment lifecycle.
   * Accepted progress also reevaluates promotion readiness for an assignment
   * that normal container processing has already moved to
   * {@code CLOSED_CATCHING_UP}. It does not infer or change source container
   * state.
   *
   * @param reportingDatanode datanode that sent the heartbeat
   * @param report progress report generated by the target-side DR task
   * @param nowMillis SCM leader time used for checkpoint throttling
   */
  public boolean handleProgressReport(DatanodeDetails reportingDatanode,
      DRContainerReplicationReportProto report, long nowMillis) {
    long actionTimerGeneration = containerActionTimers.generation();
    if (!isExpectedProgressReport(reportingDatanode, report)) {
      handleInvalidProgressReport(reportingDatanode, report, nowMillis);
      return false;
    }
    SCMDRReplicationAssignment assignment =
        getAssignment(report.getContainerID());
    if (shouldSkipAssignmentCommands(assignment)) {
      return false;
    }
    SCMDRProgressState existing = stateManager.getProgress(
        ContainerID.valueOf(report.getContainerID()));
    long lastCheckpointTime = existing == null ? 0L : existing.getLastCheckpointTime();

    // Progress tracking (non-persistent)
    SCMDRProgressState updated = SCMDRProgressState.fromReport(report, lastCheckpointTime);
    updated = withScmDurableUpdateTime(updated, existing);
    SCMDRProgressState accepted = stateManager.putProgress(updated);
    if (accepted == null) {
      return false;
    }
    if (accepted == updated) {
      containerActionTimers.clearMissingProgress(updated.getContainerID());
    }
    if (accepted != updated && existing != null &&
        report.getAssignmentEpoch() == existing.getAssignmentEpoch() &&
        report.getDurableBlockCommitSequenceId() <
            existing.getDurableBlockCommitSequenceId()) {
      LOG.warn("Ignoring DR progress regression for container {} epoch {} " +
              "from durable BCSID {} to {}", report.getContainerID(),
          report.getAssignmentEpoch(),
          existing.getDurableBlockCommitSequenceId(),
          report.getDurableBlockCommitSequenceId());
    }

    // Persistent checkpoint logic
    if (accepted == updated && shouldRun() &&
        shouldCheckpoint(updated, nowMillis,
            stateManager.getProgressCheckpoint(
                ContainerID.valueOf(updated.getContainerID())))) {
      accepted = updated.withLastCheckpointTime(nowMillis);
      accepted = stateManager.putProgress(accepted);
      if (accepted == null) {
        return false;
      }
      persistProgressCheckpoint(accepted, nowMillis);
    }
    assignment = getAssignment(report.getContainerID());
    /*
     * Progress from the assigned target is still accepted and checkpointed
     * above, preserving the latest state reported by a healthy DN. However,
     * handling accepted progress can advance the assignment lifecycle and
     * schedule additional DR commands, which must remain paused while automatic
     * shadow marks the source mapping as affected by a data center incident.
     *
     * This intentionally checks only automatic shadow. Manual shadow retains
     * its existing operator-controlled placement and pipeline behavior; making
     * it suspend persisted DR assignments would change those semantics.
     * Automatic shadow explicitly pauses active mappings until it is cleared.
     */
    if (assignment != null && shouldRun() && !isAutoShadowed(assignment)) {
      handleAcceptedProgressReport(report, accepted, nowMillis,
          actionTimerGeneration);
    }
    return true;
  }

  private void handleAcceptedProgressReport(
      DRContainerReplicationReportProto report, SCMDRProgressState progress,
      long nowMillis, long actionTimerGeneration) {
    // Eligibility to abandon may have changed while the progress checkpoint was persisted.
    if (shouldSkipAssignmentCommands(getAssignment(report.getContainerID()))) {
      return;
    }
    if (report.getStatus() ==
        DRContainerReplicationReportProto.Status.CHECKSUM_VALIDATED) {
      handleChecksumValidatedReport(report, nowMillis,
          actionTimerGeneration);
      return;
    }
    if (report.getStatus() ==
        DRContainerReplicationReportProto.Status.CHECKSUM_MISMATCH) {
      handleChecksumMismatch(report, nowMillis);
      return;
    }
    if (maybeScheduleReassignment(progress, nowMillis,
        actionTimerGeneration)) {
      return;
    }
    if (progress.getStatus() ==
        DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED) {
      maybeScheduleFullCopyFallback(progress, nowMillis);
      return;
    }
    maybeStartPromotion(getAssignment(report.getContainerID()), nowMillis);
  }

  private SCMDRProgressState withScmDurableUpdateTime(
      SCMDRProgressState updated, SCMDRProgressState existing) {
    /*
     * lastDurableUpdateTime is SCM's local view of when the target last made
     * durable progress, not a DN-owned progress timestamp. A DN may omit it,
     * especially during rolling upgrades or when reporting older task state.
     * SCM therefore fills it using the accepted report time:
     *
     * - New assignment epoch: initialize it from the first accepted report.
     * - Durable BCSID increased: move it to this report time.
     * - Same durable BCSID: keep the previous value so RPO reassignment can
     *   measure sustained lack of durable progress instead of every heartbeat.
     *
     * A valid progress report is required to have a positive reportTime, so 0
     * only represents an unset lastDurableUpdateTime.
     */
    long lastDurableUpdateTime = updated.getLastDurableUpdateTime();
    if (existing == null || existing.getAssignmentEpoch() != updated.getAssignmentEpoch()) {
      if (lastDurableUpdateTime == 0) {
        lastDurableUpdateTime = updated.getReportTime();
      }
    } else if (updated.getDurableBlockCommitSequenceId() > existing.getDurableBlockCommitSequenceId()) {
      lastDurableUpdateTime = updated.getReportTime();
    } else if (lastDurableUpdateTime == 0) {
      lastDurableUpdateTime = existing.getLastDurableUpdateTime() != 0 ?
          existing.getLastDurableUpdateTime() : existing.getReportTime();
    }
    return lastDurableUpdateTime == updated.getLastDurableUpdateTime() ?
        updated : updated.withLastDurableUpdateTime(lastDurableUpdateTime);
  }

  private void handleInvalidProgressReport(DatanodeDetails reportingDatanode,
      DRContainerReplicationReportProto report, long nowMillis) {
    if (!shouldRun() || reportingDatanode == null) {
      return;
    }
    SCMDRReplicationAssignment assignment = getAssignment(report.getContainerID());
    if (assignment == null ||
        report.getAssignmentEpoch() >= assignment.getAssignmentEpoch() ||
        assignment.getTargetDn().getID().equals(reportingDatanode.getID())) {
      return;
    }
    staleReplicaCleanupHandler.createAndRetry(report.getContainerID(),
        reportingDatanode, report.getAssignmentEpoch(),
        assignment.getAssignmentEpoch(),
        SCMDRStaleReplicaCleanup.Reason.OLD_EPOCH_REPORT, nowMillis);
  }

  /**
   * Check that the progress report is valid.
   *
   * <p>This protects SCM from treating a stale DR replica report as
   * progress for a newly issued assignment on a different target.
   * @param reporter reporting datanode
   * @param report datanode container replication report
   * @return whether the progress report is expected
   */
  private boolean isExpectedProgressReport(DatanodeDetails reporter,
      DRContainerReplicationReportProto report) {
    if (reporter == null) {
      LOG.debug("Encountered progress report with unknown datanode");
      return false;
    }
    if (!report.hasReportTime() || report.getReportTime() <= 0) {
      LOG.warn("Ignoring DR progress report for container {} from {}: " +
              "report time is not set", report.getContainerID(), reporter);
      return false;
    }
    if (report.hasLastDurableUpdateTime() && report.getLastDurableUpdateTime() < 0) {
      LOG.warn("Ignoring DR progress report for container {} from {}: " +
              "last durable update time is negative",
          report.getContainerID(), reporter);
      return false;
    }
    SCMDRReplicationAssignment assignment =
        getAssignment(report.getContainerID());
    if (assignment == null) {
      LOG.debug("Ignoring DR progress report for container {} from {}: no " +
              "active assignment", report.getContainerID(), reporter);
      return false;
    }
    if (report.getAssignmentEpoch() != assignment.getAssignmentEpoch()) {
      LOG.debug("Ignoring DR progress report for container {} from {}: " +
              "report epoch {} does not match assignment epoch {}",
          report.getContainerID(), reporter,
          report.getAssignmentEpoch(), assignment.getAssignmentEpoch());
      return false;
    }
    if (!assignment.getTargetDn().equals(reporter)) {
      LOG.debug("Ignoring DR progress report for container {} from {}: " +
              "assignment target is {}", report.getContainerID(), reporter,
          assignment.getTargetDn());
      return false;
    }
    if (!assignment.getTargetDn().equals(
        DatanodeDetails.getFromProtoBuf(report.getTarget()))) {
      LOG.debug("Ignoring DR progress report for container {} from {}: " +
              "report target does not match assignment target",
          report.getContainerID(), reporter);
      return false;
    }
    if (!assignment.getSourceDns().contains(
        DatanodeDetails.getFromProtoBuf(report.getSource()))) {
      LOG.debug("Ignoring DR progress report for container {} from {}: " +
              "report source is not in assignment sources",
          report.getContainerID(), reporter);
      return false;
    }
    return true;
  }

  public SCMDRReplicationAssignment getAssignment(long containerID) {
    return stateManager.getAssignment(ContainerID.valueOf(containerID));
  }

  public SCMDRProgressCheckpoint getProgressCheckpoint(long containerID) {
    return stateManager.getProgressCheckpoint(ContainerID.valueOf(containerID));
  }

  public List<SCMDRReplicationAssignment> listAssignments(
      long startContainerID, int count) {
    return new ArrayList<>(stateManager.getAssignmentsAfter(
        ContainerID.valueOf(startContainerID), count));
  }

  private SCMDRProgressState getProgress(long containerID) {
    return stateManager.getProgress(ContainerID.valueOf(containerID));
  }

  public DatanodeAdminDRStatus checkAdminTransitionAllowed(
      DatanodeDetails datanode) throws NodeNotFoundException {
    if (!isEnabled()) {
      return DatanodeAdminDRStatus.allowed();
    }
    Objects.requireNonNull(placementPolicy, "placementPolicy");
    DatanodeAdminDRStatus.Builder status = new DatanodeAdminDRStatus.Builder();
    checkTargetDatanodeAssignmentsForAdmin(datanode, status);
    checkSourceDatanodeContainersForAdmin(datanode, status);
    return status.build();
  }

  /**
   * Checks whether the target datanode is still required as the host for an active DR
   * assignment.
   *
   * <p>A target / host-DC datanode can only finish maintenance or decommission once DR no
   * longer depends on it as the host of a non-promoted assignment. Promoted
   * assignments are ignored because the replica has already caught up and normal
   * admin workflow checks can decide whether the datanode may transition. Stale
   * assignments whose container has disappeared, empty closed containers, and
   * assignments whose host already has a caught-up normal or hidden DR
   * replica are also ignored so stale DR metadata cannot keep a datanode in
   * admin workflow.
   */
  private void checkTargetDatanodeAssignmentsForAdmin(
      DatanodeDetails datanode, DatanodeAdminDRStatus.Builder status) {
    for (SCMDRReplicationAssignment assignment : stateManager.getAssignments()) {
      if (assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED &&
          assignment.getTargetDn().getID().equals(datanode.getID())) {
        ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
        ContainerInfo container;
        Set<ContainerReplica> replicas;
        try {
          container = this.containerManager.getContainer(containerID);
          replicas = this.containerManager.getContainerReplicas(containerID);
        } catch (ContainerNotFoundException ex) {
          LOG.debug("Ignoring stale DR assignment for missing container {} " +
              "while checking admin transition for {}", containerID, datanode);
          continue;
        }
        if (EmptyContainerHandler.isContainerEmptyAndClosed(container, replicas) ||
            hasTargetReplicaCaughtUp(assignment, container, replicas) ||
            hasHiddenTargetReplicaCaughtUp(assignment, container)) {
          continue;
        }
        // Host-DC datanode is still the active host for unfinished DR work.
        status.add(ContainerID.valueOf(assignment.getContainerID()),
            DatanodeAdminDRReason.ACTIVE_DR_REPLICATION);
      }
    }
  }

  /**
   * Checks source-side containers on the datanode before allowing the admin
   * workflow to complete.
   *
   * <p>For DR-managed RATIS/THREE containers, the source datanode should not be
   * the only place DR can continue from. If no assignment exists yet, admin
   * workflow is allowed to continue because DR assignments are created only by
   * the normal write allocation path. Otherwise, the container must be closed or
   * quasi-closed with a final sequence id, have an already caught-up host-DC
   * replica, or have a DR assignment that includes another viable source
   * datanode. Empty closed containers are skipped because they have no data to
   * protect.
   */
  private void checkSourceDatanodeContainersForAdmin(
      DatanodeDetails datanode, DatanodeAdminDRStatus.Builder status)
      throws NodeNotFoundException {
    for (ContainerID containerID : nodeManager.getContainers(datanode)) {
      ContainerInfo container;
      Set<ContainerReplica> replicas;
      try {
        container = this.containerManager.getContainer(containerID);
        replicas = this.containerManager.getContainerReplicas(containerID);
      } catch (ContainerNotFoundException ex) {
        continue;
      }
      if (!isRatisThree(container)) {
        continue;
      }
      if (EmptyContainerHandler.isContainerEmptyAndClosed(container, replicas)) {
        continue;
      }
      SCMDRReplicationAssignment assignment = getAssignment(container.getContainerID());
      if (assignment == null) {
        // Admin workflow observes existing DR work; new assignments are created
        // only by the normal write allocation path.
        continue;
      }
      if (!isClosedOrQuasiClosed(container) || container.getSequenceId() <= 0) {
        status.add(containerID, DatanodeAdminDRReason.SOURCE_NOT_CLOSED);
        continue;
      }
      String sourceDataCenter = placementPolicy.dataCenter(datanode);
      if (hasCaughtUpHostReplica(container, replicas, sourceDataCenter)) {
        continue;
      }
      if (!hasAlternateSource(assignment.getSourceDns(), datanode)) {
        // Source-DC datanode is the only assignment source left for DR catch-up.
        // So we need to wait until another source DN to come up
        status.add(containerID, DatanodeAdminDRReason.NO_ALTERNATE_SOURCE);
      }
    }
  }

  private static boolean isRatisThree(final ContainerInfo container) {
    ReplicationConfig replicationConfig = container.getReplicationConfig();
    return replicationConfig.getReplicationType() ==
        HddsProtos.ReplicationType.RATIS &&
        ReplicationConfig.getLegacyFactor(replicationConfig) ==
            HddsProtos.ReplicationFactor.THREE;
  }

  private static boolean isClosedOrQuasiClosed(final ContainerInfo container) {
    return container.getState() == HddsProtos.LifeCycleState.CLOSED ||
        container.getState() == HddsProtos.LifeCycleState.QUASI_CLOSED;
  }

  private static boolean hasTargetReplicaCaughtUp(
      final SCMDRReplicationAssignment assignment, final ContainerInfo container,
      final Set<ContainerReplica> replicas) {
    if (container.getState() != HddsProtos.LifeCycleState.CLOSED) {
      // There is no concept of QUASI_CLOSED in DR replica, so it should be CLOSED
      return false;
    }
    for (ContainerReplica replica : replicas) {
      if (replica.getState() == ContainerReplicaProto.State.CLOSED &&
          replica.getSequenceId() != null &&
          replica.getSequenceId() >=
              assignment.getSourceBlockCommitSequenceId() &&
          replica.getDatanodeDetails().getID().equals(
              assignment.getTargetDn().getID())) {
        return true;
      }
    }
    return false;
  }

  private boolean hasHiddenTargetReplicaCaughtUp(
      SCMDRReplicationAssignment assignment, ContainerInfo container) {
    if (container.getState() != HddsProtos.LifeCycleState.CLOSED) {
      return false;
    }
    for (DRReplicaReport report : stateManager.getDrReplicaReports()) {
      if (report.getContainerID() == assignment.getContainerID() &&
          report.getDatanode().getID().equals(
              assignment.getTargetDn().getID()) &&
          report.getDiagnostic() == DRReplicaDiagnostic.ACTIVE_TARGET &&
          report.getState() == ContainerReplicaProto.State.CLOSED &&
          report.getDurableBlockCommitSequenceId() >=
              assignment.getSourceBlockCommitSequenceId()) {
        return true;
      }
    }
    return false;
  }

  private boolean hasCaughtUpHostReplica(ContainerInfo container,
      Set<ContainerReplica> replicas, String sourceDataCenter) {
    if (sourceDataCenter == null) {
      return false;
    }
    ContainerReplicaProto.State expectedReplicaState =
        container.getState() == HddsProtos.LifeCycleState.QUASI_CLOSED ?
            ContainerReplicaProto.State.QUASI_CLOSED :
            ContainerReplicaProto.State.CLOSED;
    for (ContainerReplica replica : replicas) {
      if (replica.getState() == expectedReplicaState &&
          replica.getSequenceId() != null &&
          replica.getSequenceId() >= container.getSequenceId() &&
          !sourceDataCenter.equals(placementPolicy.dataCenter(replica.getDatanodeDetails()))) {
        return true;
      }
    }
    return false;
  }

  private boolean hasAlternateSource(List<DatanodeDetails> sourceDns,
      DatanodeDetails datanode) {
    for (DatanodeDetails source : sourceDns) {
      if (!source.getID().equals(datanode.getID()) &&
          isValidAlternateSource(source)) {
        return true;
      }
    }
    return false;
  }

  private boolean isValidAlternateSource(DatanodeDetails source) {
    try {
      // We want the source to not also undergoes maintenance or decommissioning
      return nodeManager.getNodeStatus(source).isNodeWritable();
    } catch (NodeNotFoundException ex) {
      return false;
    }
  }

  /**
   * Starts full-copy fallback when a live progress report proves streaming can
   * no longer complete incrementally.
   */
  private void maybeScheduleFullCopyFallback(SCMDRProgressState progress,
      long nowMillis) {
    if (!shouldRun() ||
        progress == null ||
        progress.getStatus() !=
            DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED) {
      return;
    }
    SCMDRReplicationAssignment assignment =
        getAssignment(progress.getContainerID());
    if (assignment == null ||
        assignment.getAssignmentEpoch() != progress.getAssignmentEpoch()) {
      return;
    }

    if (assignment.getState().isFallbackCopyPendingOrPromoted()) {
      return;
    }

    LOG.warn("DR target reported fallback required for container {} epoch {} " +
            "at BCSID {} with failure code {}: {}",
        progress.getContainerID(), progress.getAssignmentEpoch(),
        progress.getSourceBlockCommitSequenceId(), progress.getFailureCode(),
        progress.getMessage());
    transitionToFallbackAndSchedule(progress.getContainerID(),
        progress.getSourceBlockCommitSequenceId(), nowMillis);
  }

  private boolean maybeScheduleReassignment(SCMDRProgressState progress,
      long nowMillis, long actionTimerGeneration) {
    if (!shouldRun() || progress == null) {
      return false;
    }
    SCMDRReplicationAssignment assignment = getAssignment(progress.getContainerID());
    if (!isReassignable(assignment, progress.getAssignmentEpoch())) {
      return false;
    }
    SCMDRStaleReplicaCleanup.Reason reason = null;
    if (progress.getStatus() ==
        DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED) {
      reason = SCMDRStaleReplicaCleanup.Reason.TARGET_CONTAINER_EXISTS;
    } else if (shouldReassignForCriticalRpo(assignment, progress,
        nowMillis)) {
      reason = SCMDRStaleReplicaCleanup.Reason.REASSIGNED_RPO_BREACH;
    }
    if (reason != null) {
      return reassignAssignment(assignment, reason, nowMillis,
          actionTimerGeneration);
    }
    return false;
  }

  private boolean shouldReassignForCriticalRpo(
      SCMDRReplicationAssignment assignment, SCMDRProgressState progress,
      long nowMillis) {
    if (!config.isRpoReassignmentEnabled()) {
      return false;
    }
    if (!isRpoReassignmentStatus(progress.getStatus())) {
      return false;
    }
    if (getRpoState(progress.getContainerID(), nowMillis) !=
        RPOState.CRITICAL) {
      return false;
    }
    if (isInRpoReassignmentCooldown(progress.getContainerID(), nowMillis)) {
      return false;
    }
    return hasSustainedNoDurableProgress(progress, nowMillis);
  }

  private static boolean isRpoReassignmentStatus(
      DRContainerReplicationReportProto.Status status) {
    return status == DRContainerReplicationReportProto.Status.STREAMING ||
        status == DRContainerReplicationReportProto.Status.CAUGHT_UP ||
        status == DRContainerReplicationReportProto.Status.NO_NEW_DELTAS;
  }

  private boolean hasSustainedNoDurableProgress(SCMDRProgressState progress,
      long nowMillis) {
    long lastDurableUpdateTime = progress.getLastDurableUpdateTime();
    return lastDurableUpdateTime > 0 &&
        nowMillis - lastDurableUpdateTime >=
            config.getRpoCriticalThreshold().toMillis();
  }

  private boolean isInRpoReassignmentCooldown(long containerID,
      long nowMillis) {
    return containerActionTimers.isInReassignmentCooldown(containerID,
        nowMillis, config.getReassignmentCooldown().toMillis());
  }

  private ReconciliationAction maybeReassignUnresponsiveTarget(
      SCMDRReplicationAssignment assignment, long nowMillis,
      long actionTimerGeneration) {
    if (!isUnresponsiveReassignable(assignment)) {
      if (assignment != null) {
        containerActionTimers.clearTargetUnhealthy(
            assignment.getContainerID());
      }
      return ReconciliationAction.NONE;
    }
    boolean promotingOrFallbackCopyPending =
        assignment.getState().isPromotingOrFallbackCopyPending();
    long timeoutStartTime;
    if (promotingOrFallbackCopyPending) {
      timeoutStartTime =
          containerActionTimers.targetUnhealthyTimeoutStartTime(assignment,
              getTargetHealth(assignment.getTargetDn()), nowMillis,
              actionTimerGeneration);
    } else {
      SCMDRProgressState progress = getProgress(assignment.getContainerID());
      timeoutStartTime =
          containerActionTimers.unresponsiveTimeoutStartTime(assignment,
              progress, nowMillis, actionTimerGeneration);
    }
    if (timeoutStartTime <= 0) {
      return ReconciliationAction.NONE;
    }
    if (nowMillis - timeoutStartTime <
        config.getTargetUnresponsiveTimeout().toMillis()) {
      return ReconciliationAction.NONE;
    }
    if (reassignAssignment(assignment,
        SCMDRStaleReplicaCleanup.Reason.REASSIGNED_UNRESPONSIVE, nowMillis,
        actionTimerGeneration)) {
      return ReconciliationAction.REASSIGNED;
    }
    // No datanode command was sent, so retry the current assignment this pass.
    return ReconciliationAction.NONE;
  }

  private static boolean isUnresponsiveReassignable(
      SCMDRReplicationAssignment assignment) {
    return assignment != null &&
        assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED;
  }

  private TargetHealth getTargetHealth(DatanodeDetails target) {
    try {
      NodeStatus status = nodeManager.getNodeStatus(target);
      if (status == null) {
        return TargetHealth.UNKNOWN;
      }
      return status.isNodeWritable() ? TargetHealth.HEALTHY :
          TargetHealth.UNHEALTHY;
    } catch (NodeNotFoundException ex) {
      LOG.debug("DR target {} is not registered", target, ex);
      return TargetHealth.UNHEALTHY;
    } catch (RuntimeException ex) {
      LOG.debug("Unable to get node status for DR target {}", target, ex);
      return TargetHealth.UNKNOWN;
    }
  }

  private static boolean isReassignable(SCMDRReplicationAssignment assignment,
      long expectedEpoch) {
    return assignment != null &&
        assignment.getAssignmentEpoch() == expectedEpoch &&
        assignment.getState().isOpenOrClosedCatchingUp();
  }

  private boolean reassignAssignment(SCMDRReplicationAssignment assignment,
      SCMDRStaleReplicaCleanup.Reason reason, long nowMillis,
      long actionTimerGeneration) {
    if (isReassignmentLimitReached(assignment)) {
      persistBlockedReassignmentCheckpoint(assignment, nowMillis,
          SCMDRProgressCheckpoint.FailureCode
              .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS,
          "Maximum DR reassignment attempts reached");
      return false;
    }
    List<DatanodeDetails> candidateTargets =
        cleanCandidateTargets(assignment);
    SCMDRPlacementPolicy.Result placement = placementPolicy.chooseTarget(
        assignment.getSourceDns(), candidateTargets, scmContainerSize);
    if (!placement.isSuccess()) {
      LOG.warn("Unable to reassign DR container {} epoch {}: {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(),
          placement.getReason());
      persistBlockedReassignmentCheckpoint(assignment, nowMillis,
          SCMDRProgressCheckpoint.FailureCode
              .REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET,
          placement.getReason());
      return false;
    }
    // The PlacementPolicy#chooseTarget should not return the current target DN as reassigned target
    // However, we defensively check here in case PlacementPolicy#chooseTarget misbehaves.
    if (placement.getTarget().getID().equals(
        assignment.getTargetDn().getID())) {
      String placementReason = "Placement selected the current DR target";
      LOG.warn("Unable to reassign DR container {} epoch {}: {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(),
          placementReason);
      persistBlockedReassignmentCheckpoint(assignment, nowMillis,
          SCMDRProgressCheckpoint.FailureCode
              .REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET,
          placementReason);
      return false;
    }
    SCMDRReplicationAssignment.State reassignmentState;
    try {
      reassignmentState = assignment.getReassignmentState();
    } catch (InvalidStateTransitionException ex) {
      LOG.warn("Unable to reassign DR container {} epoch {} from state {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(),
          assignment.getState(), ex);
      return false;
    }
    // Reassignment creates a new epoch.
    long nextEpoch = nextAssignmentEpoch(assignment.getContainerID(),
        assignment, getProgress(assignment.getContainerID()));
    if (nextEpoch <= assignment.getAssignmentEpoch()) {
      return false;
    }
    SCMDRReplicationAssignment replacement =
        assignment.toBuilder()
            .setAssignmentEpoch(nextEpoch)
            .setTargetDn(placement.getTarget())
            .setTargetDataCenter(placement.getTargetDataCenter())
            .setState(reassignmentState)
            .setCreatedTime(nowMillis)
            .setStateEnterTime(nowMillis)
            .setPreviousState(assignment.getState())
            .setPreviousStateEnterTime(assignment.getStateEnterTime())
            .setUpdatedTime(nowMillis)
            .setReassignmentCount(assignment.getReassignmentCount() + 1)
            .build();
    SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(
        assignment.getContainerID(), assignment.getTargetDn(),
        assignment.getAssignmentEpoch(), nextEpoch, reason, nowMillis,
        nowMillis, nowMillis);
    if (!recordTargetAllocation(replacement, true)) {
      LOG.warn("Unable to reserve target DN {} for DR reassignment of container {}",
          replacement.getTargetDn(), replacement.getContainerID());
      return false;
    }
    SCMDRReplicationAssignment stored;
    try {
      SCMDRProtocol.SCMDRReplicationAssignmentProto updated =
          stateManager.reassignAssignment(
              HddsProtos.ContainerID.newBuilder()
                  .setId(assignment.getContainerID()).build(),
              assignment.getAssignmentEpoch(), replacement.toProtobuf(),
              cleanup.toProtobuf());
      stored = SCMDRReplicationAssignment.fromProtobuf(updated);
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to confirm DR container {} reassignment from epoch {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(), e);
      stored = getAssignment(assignment.getContainerID());
    }
    if (stored == null || stored.getAssignmentEpoch() != nextEpoch ||
        !stored.getTargetDn().getID().equals(replacement.getTargetDn().getID())) {
      removeTargetAllocation(replacement);
      return false;
    }
    try {
      removeTargetAllocation(assignment);
      sendReassignmentCommand(stored, nowMillis, actionTimerGeneration);
      sendCleanupStaleTargetContainerCommand(assignment);
      containerActionTimers.clearMissingProgress(assignment.getContainerID());
      containerActionTimers.clearTargetUnhealthy(assignment.getContainerID());
      containerActionTimers.clearPromotionCommandTime(
          assignment.getContainerID());
      containerActionTimers.recordReassignment(assignment.getContainerID(),
          nowMillis, actionTimerGeneration);
      LOG.info("Reassigned DR container {} from target DN {} to DN {} from epoch {} to epoch {} for reason {}: {}",
              stored.getContainerID(),
              assignment.getTargetDn(),
              stored.getTargetDn(),
              assignment.getAssignmentEpoch(),
              stored.getAssignmentEpoch(), cleanup.getReason(), stored);
      return true;
    } catch (RuntimeException e) {
      LOG.warn("DR container {} was reassigned from epoch {} to epoch {}, " +
              "but post-persistence handling failed",
          assignment.getContainerID(), assignment.getAssignmentEpoch(),
          stored.getAssignmentEpoch(), e);
      return true;
    }
  }

  private void sendReassignmentCommand(
      SCMDRReplicationAssignment assignment, long nowMillis,
      long actionTimerGeneration) {
    if (assignment.getState() ==
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING) {
      sendFallbackCopyCommand(assignment);
    } else {
      sendStartTargetContainerReplicationCommand(assignment, nowMillis,
          actionTimerGeneration);
    }
  }

  private boolean isReassignmentLimitReached(
      SCMDRReplicationAssignment assignment) {
    return assignment.getReassignmentCount() >=
        config.getReassignmentMaxAttempts();
  }

  private List<DatanodeDetails> cleanCandidateTargets(
      SCMDRReplicationAssignment assignment) {
    Set<DatanodeID> excluded = assignment.getSourceDns().stream()
        .map(DatanodeDetails::getID)
        .collect(Collectors.toSet());
    // Exclude the current target DN that triggers the reassignment
    excluded.add(assignment.getTargetDn().getID());
    for (DRReplicaReport report : stateManager.getDrReplicaReports()) {
      if (report.getContainerID() == assignment.getContainerID()) {
        excluded.add(report.getDatanode().getID());
      }
    }
    // Exclude the previous stale host DC replicas since we don't know whether
    // the cleanup is done
    for (SCMDRStaleReplicaCleanup cleanup :
        stateManager.getStaleReplicaCleanups()) {
      if (cleanup.getContainerID() == assignment.getContainerID()) {
        excluded.add(cleanup.getStaleDatanode().getID());
      }
    }
    return nodeManager.getNodes(NodeStatus.inServiceHealthy()).stream()
        .filter(dn -> !excluded.contains(dn.getID()))
        .collect(Collectors.toList());
  }

  private void persistBlockedReassignmentCheckpoint(
      SCMDRReplicationAssignment assignment, long nowMillis,
      SCMDRProgressCheckpoint.FailureCode failureCode, String reason) {
    SCMDRProgressState progress = getProgress(assignment.getContainerID());
    SCMDRProgressCheckpoint existingCheckpoint = stateManager.getProgressCheckpoint(
            ContainerID.valueOf(assignment.getContainerID()));
    long durableBcsId;
    long sourceBcsId;
    long oldestUnrecoveredPutBlockTime;
    long lastDurableUpdateTime;
    if (progress != null) {
      durableBcsId = progress.getDurableBlockCommitSequenceId();
      sourceBcsId = progress.getSourceBlockCommitSequenceId();
      oldestUnrecoveredPutBlockTime = progress.getOldestUnrecoveredPutBlockTime();
      lastDurableUpdateTime = progress.getLastDurableUpdateTime();
    } else if (existingCheckpoint != null) {
      durableBcsId = existingCheckpoint.getDurableBlockCommitSequenceId();
      sourceBcsId = existingCheckpoint.getSourceBlockCommitSequenceId();
      oldestUnrecoveredPutBlockTime = existingCheckpoint.getOldestUnrecoveredPutBlockTime();
      lastDurableUpdateTime = existingCheckpoint.getLastDurableUpdateTime();
    } else {
      durableBcsId = 0;
      sourceBcsId = assignment.getSourceBlockCommitSequenceId();
      oldestUnrecoveredPutBlockTime = 0;
      lastDurableUpdateTime = 0;
    }
    String targetDnUuid = assignment.getTargetDn().getUuidString();
    SCMDRProgressState blocked = new SCMDRProgressState.Builder()
        .setContainerID(assignment.getContainerID())
        .setAssignmentEpoch(assignment.getAssignmentEpoch())
        .setTargetDatanodeUuid(targetDnUuid)
        .setDurableBlockCommitSequenceId(durableBcsId)
        .setSourceBlockCommitSequenceId(sourceBcsId)
        .setLatestSourcePutBlockTime(0L)
        .setOldestUnrecoveredPutBlockTime(oldestUnrecoveredPutBlockTime)
        .setLastDurableUpdateTime(lastDurableUpdateTime)
        .setActiveSourceUuid("")
        .setLastFailedSourceUuid("")
        .setFailureCode(failureCode.name())
        .setBytesApplied(0L)
        .setBatchesApplied(0L)
        .setReportTime(nowMillis)
        .setStatus(DRContainerReplicationReportProto.Status
            .REASSIGNMENT_REQUIRED)
        .setMessage(blockedReassignmentMessage(failureCode, reason))
        .setLastCheckpointTime(nowMillis)
        .build();
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        blocked, nowMillis, nowMillis);
    try {
      if (isSameBlockedReassignmentCheckpoint(existingCheckpoint, checkpoint)) {
        return;
      }
      stateManager.putProgressCheckpoint(checkpoint.toProtobuf());
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to persist blocked DR reassignment checkpoint for " +
              "container {} epoch {}", assignment.getContainerID(),
          assignment.getAssignmentEpoch(), e);
    }
  }

  private static boolean isSameBlockedReassignmentCheckpoint(
      SCMDRProgressCheckpoint existing, SCMDRProgressCheckpoint checkpoint) {
    return existing != null &&
        existing.getAssignmentEpoch() == checkpoint.getAssignmentEpoch() &&
        existing.getFailureCode() == checkpoint.getFailureCode() &&
        existing.getFailureMessage().equals(checkpoint.getFailureMessage()) &&
        existing.getDurableBlockCommitSequenceId() ==
            checkpoint.getDurableBlockCommitSequenceId() &&
        existing.getSourceBlockCommitSequenceId() ==
            checkpoint.getSourceBlockCommitSequenceId() &&
        existing.getOldestUnrecoveredPutBlockTime() ==
            checkpoint.getOldestUnrecoveredPutBlockTime() &&
        existing.getLastDurableUpdateTime() ==
            checkpoint.getLastDurableUpdateTime();
  }

  private static String blockedReassignmentMessage(
      SCMDRProgressCheckpoint.FailureCode failureCode, String reason) {
    if (reason != null) {
      return reason;
    }
    if (failureCode == SCMDRProgressCheckpoint.FailureCode
        .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS) {
      return "Maximum DR reassignment attempts reached";
    }
    return "No clean DR target available";
  }

  private boolean isReadyForPromotion(@Nullable SCMDRReplicationAssignment assignment) {
    if (assignment == null || assignment.getState() != SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP) {
      return false;
    }
    long durableBcsId = durableBlockCommitSequenceId(assignment.getContainerID(), assignment);
    return durableBcsId >= assignment.getSourceBlockCommitSequenceId();
  }

  private SCMDRReplicationAssignment markPromotionInProgressAndGet(
      long containerID, long nowMillis) {
    return transitionAssignment(containerID,
        SCMDRReplicationAssignment.Event.START_PROMOTION, 0L, nowMillis);
  }

  private void maybeStartPromotion(
      @Nullable SCMDRReplicationAssignment assignment, long nowMillis) {
    if (!shouldRun() || isAutoShadowed(assignment) || !isReadyForPromotion(assignment)) {
      return;
    }
    sendValidationCommand(assignment);
  }

  private void handleChecksumValidatedReport(
      DRContainerReplicationReportProto report, long nowMillis,
      long actionTimerGeneration) {
    if (!shouldRun()) {
      return;
    }
    SCMDRReplicationAssignment assignment =
        getAssignment(report.getContainerID());
    DatanodeDetails validatedSource =
        getValidatedChecksumSource(assignment, report);
    if (assignment == null ||
        assignment.getState() !=
            SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP ||
        validatedSource == null) {
      LOG.debug("Ignoring DR checksum validation report for container {} " +
              "epoch {}: assignment state is {} or report source/BCSID is " +
              "invalid",
          report.getContainerID(), report.getAssignmentEpoch(),
          assignment == null ? "missing" : assignment.getState());
      return;
    }
    SCMDRReplicationAssignment promoting = markPromotionInProgressAndGet(
        assignment.getContainerID(), nowMillis);
    if (promoting != null &&
        promoting.getState() == SCMDRReplicationAssignment.State.PROMOTING) {
      LOG.info("DR checksum validated for container {} epoch {} at BCSID {} " +
              "from source {}; scheduling promotion",
          report.getContainerID(), report.getAssignmentEpoch(),
          report.getSourceBlockCommitSequenceId(),
          validatedSource.getUuidString());
      sendPromotionCommand(promoting, nowMillis, actionTimerGeneration);
    }
  }

  private void handleChecksumMismatch(
      DRContainerReplicationReportProto report, long nowMillis) {
    if (!shouldRun()) {
      return;
    }
    SCMDRReplicationAssignment assignment =
        getAssignment(report.getContainerID());
    if (assignment == null ||
        assignment.getState() !=
            SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP ||
        getValidatedChecksumSource(assignment, report) == null) {
      LOG.debug("Ignoring DR checksum mismatch report for container {} epoch " +
              "{}: assignment state is {} or report source/BCSID is invalid",
          report.getContainerID(), report.getAssignmentEpoch(),
          assignment == null ? "missing" : assignment.getState());
      return;
    }
    LOG.warn("DR checksum mismatch accepted for container {} epoch {} at " +
            "BCSID {} from source {}; scheduling full-copy fallback",
        report.getContainerID(), report.getAssignmentEpoch(),
        report.getSourceBlockCommitSequenceId(), report.getActiveSourceUuid());
    transitionToFallbackAndSchedule(assignment.getContainerID(),
        assignment.getSourceBlockCommitSequenceId(), nowMillis);
  }

  @Nullable
  private DatanodeDetails getValidatedChecksumSource(
      @Nullable SCMDRReplicationAssignment assignment,
      DRContainerReplicationReportProto report) {
    if (assignment == null || !report.hasActiveSourceUuid() ||
        !report.hasSourceBlockCommitSequenceId() ||
        report.getDurableBlockCommitSequenceId() !=
            assignment.getSourceBlockCommitSequenceId() ||
        report.getSourceBlockCommitSequenceId() !=
            assignment.getSourceBlockCommitSequenceId()) {
      return null;
    }
    DatanodeDetails reportSource =
        DatanodeDetails.getFromProtoBuf(report.getSource());
    if (!assignment.getSourceDns().contains(reportSource) ||
        !reportSource.getUuidString().equals(report.getActiveSourceUuid())) {
      return null;
    }
    return reportSource;
  }

  /**
   * Performs DR pre-processing for a container replica report.
   *
   * <p>This method must run before normal container report processing. It
   * classifies DR replicas so callers can exclude them from NodeManager
   * and ContainerManager, records DR target state, handles target cleanup,
   * and recognizes a target that has already been promoted to a normal
   * replica.
   *
   * <p>This method deliberately does not advance the source container
   * lifecycle. The supplied {@link ContainerInfo} still represents SCM state
   * from before normal replica reconciliation and may not include a transition
   * such as {@code CLOSING -> CLOSED}. Callers must invoke
   * {@link #handleSourceContainerState(ContainerInfo)} after successful normal
   * processing with the refreshed container state.
   *
   * @param datanode datanode
   * @param container container
   * @param replica replica
   * @return whether the replica is DR and must be excluded from normal
   *     container management
   */
  public boolean handleContainerReplicaReport(@Nonnull DatanodeDetails datanode,
      ContainerInfo container, @Nonnull ContainerReplicaProto replica) {
    if (container == null) {
      if (replica.getState() == ContainerReplicaProto.State.DELETED) {
        handleTargetReplicaCleanupComplete(datanode, replica.getContainerID(),
            replica.hasDrAssignmentEpoch() ? replica.getDrAssignmentEpoch() :
                0L, Time.now());
      }
      // Unrecognized container
      LOG.debug("Ignore container report from datanode {} for container {} since SCM cannot find the container",
          datanode, replica.getContainerID());
      return false;
    }

    if (!(container.getReplicationConfig() instanceof RatisReplicationConfig) ||
        ((RatisReplicationConfig)container.getReplicationConfig()).getReplicationFactor()
                != HddsProtos.ReplicationFactor.THREE) {
      return false;
    }

    LOG.debug("Handle DR related container report from datanode {} for container {}",
            datanode, replica);

    boolean isDrReplica = replica.getIsDRReplica();
    if (replica.getState() == ContainerReplicaProto.State.DELETED) {
      handleTargetReplicaCleanupComplete(datanode, container.getContainerID(),
          replica.hasDrAssignmentEpoch() ? replica.getDrAssignmentEpoch() :
              0L, Time.now());
      return isDrReplica;
    }
    if (isDrReplica) {
      recordDrReplicaReport(datanode, replica);
      maybeScheduleStaleReplicaCleanup(datanode, replica, Time.now());
    } else {
      // isDRReplica=false can mean two things depending on the assignmentEpoch
      // Case 1: assignmentEpoch is true, this means that the container replica
      // was a DR replica that was promoted.
      // Case2: assignmentEpoch is false, this means that the container replica
      // was not a DR replica
      handlePossiblePromotedReplica(datanode, container, replica);
    }
    return isDrReplica;
  }

  /**
   * Since DR replica is not included in the Container Replicas, we store the DR replica
   * in a separate DrReplicaReport state.
   * @param datanode datanode that has a DR replica
   * @param replica DR replica
   */
  public void recordDrReplicaReport(DatanodeDetails datanode,
      ContainerReplicaProto replica) {
    long containerID = replica.getContainerID();
    if (replica.getState() == ContainerReplicaProto.State.DELETED) {
      stateManager.removeDrReplicaReport(ContainerID.valueOf(containerID),
          datanode);
      return;
    }
    long durableBcsId = replica.getBlockCommitSequenceId();
    SCMDRReplicationAssignment assignment = getAssignment(containerID);
    long assignmentEpoch = replica.hasDrAssignmentEpoch() ?
        replica.getDrAssignmentEpoch() : assignment == null ? -1L :
        assignment.getAssignmentEpoch();
    DRReplicaDiagnostic diagnostic = diagnosticForDrReplicaReport(
        datanode, assignment, assignmentEpoch);
    stateManager.putDrReplicaReport(
        new DRReplicaReport(replica.getContainerID(), datanode,
            replica.getBlockCommitSequenceId(), durableBcsId,
            replica.getState(), assignmentEpoch, System.currentTimeMillis(),
            diagnostic));
    if (diagnostic == DRReplicaDiagnostic.ACTIVE_TARGET ||
        diagnostic == DRReplicaDiagnostic.PROMOTED) {
      removeTargetAllocation(assignment);
    }
  }

  /**
   * Removes a DR replica report that is no longer valid for accounting.
   *
   * @param datanode datanode whose DR report should be removed
   * @param containerID container ID
   */
  public void removeDrReplicaReport(DatanodeDetails datanode,
      long containerID) {
    stateManager.removeDrReplicaReport(
        ContainerID.valueOf(containerID), datanode);
  }

  /**
   * Removes the DR replica reports of a datanode for the containers missing
   * from its full container report, i.e. the DR replicas which are gone.
   * For example, a full-copy fallback waits for the partial DR replica of
   * the target to be gone before pushing a full copy to the target.
   *
   * @param datanode datanode which sent the full container report
   * @param reportedContainerIDs the containers in the full container report
   */
  public void removeMissingDrReplicaReports(DatanodeDetails datanode, Set<Long> reportedContainerIDs) {
    for (DRReplicaReport report : stateManager.getDrReplicaReports()) {
      if (report.getDatanode().getID().equals(datanode.getID()) &&
          !reportedContainerIDs.contains(report.getContainerID())) {
        LOG.debug("Removing DR replica report of container {} missing from the full container report of {}",
            report.getContainerID(), datanode);
        stateManager.removeDrReplicaReport(ContainerID.valueOf(report.getContainerID()), datanode);
      }
    }
  }

  private void maybeScheduleStaleReplicaCleanup(DatanodeDetails datanode,
      ContainerReplicaProto replica, long nowMillis) {
    if (!shouldRun() || !replica.hasDrAssignmentEpoch() ||
        replica.getDrAssignmentEpoch() <= 0) {
      return;
    }
    long containerID = replica.getContainerID();
    SCMDRReplicationAssignment assignment = getAssignment(containerID);
    DRReplicaDiagnostic diagnostic = diagnosticForDrReplicaReport(
        datanode, assignment, replica.getDrAssignmentEpoch());
    if (diagnostic == DRReplicaDiagnostic.ACTIVE_TARGET ||
        diagnostic == DRReplicaDiagnostic.PROMOTED) {
      return;
    }
    long supersedingEpoch = assignment == null ? replica.getDrAssignmentEpoch() :
        assignment.getAssignmentEpoch();
    staleReplicaCleanupHandler.createAndRetry(containerID, datanode,
        replica.getDrAssignmentEpoch(), supersedingEpoch,
        SCMDRStaleReplicaCleanup.Reason.STALE_REPLICA_REPORT, nowMillis);
  }

  /**
   * Handle a host DC target replica cleanup report.
   *
   * <p>The volatile DR report is removed even when this SCM service is not
   * running, matching normal DR report cache maintenance. Stale cleanup
   * rows are completed only when this service is running and the report
   * includes a positive assignment epoch identifying the matching cleanup.
   */
  public void handleTargetReplicaCleanupComplete(DatanodeDetails datanode,
      long containerID, long assignmentEpoch, long nowMillis) {
    stateManager.removeDrReplicaReport(ContainerID.valueOf(containerID), datanode);
    if (!shouldRun() || assignmentEpoch <= 0) {
      // TODO(DR): Check whether we still need to accept DR report if DR is disabled
      return;
    }
    staleReplicaCleanupHandler.complete(datanode, containerID,
        assignmentEpoch);
  }

  /**
   * Get the last known locations of DR replica nodes. Candidates are ordered
   * by the following evidence:
   * <ol>
   * <li>In-memory progress state</li>
   * <li>Progress checkpoint</li>
   * <li>Assignment</li>
   * </ol>
   *
   * <p>This is intentionally best effort: stale progress and checkpoints can
   * identify a former reassigned target that still has readable data. A target
   * is excluded only when its progress explicitly proves that it cannot serve
   * a read: reassignment is required, or fallback is required because a closed
   * source has no data on the target. Other replication failures and lag do not
   * make an existing replica unreadable.</p>
   *
   * @param containerID container ID
  * @return list containing the last known location of the DR replica node
   *         or an empty list if DR is disabled, the DR replica has been
   *         promoted, or no assignment exists.
   */
  public List<DatanodeDetails> getActiveDrReplicaDatanodes(long containerID) {
    if (!isEnabled()) {
      return Collections.emptyList();
    }
    SCMDRReplicationAssignment assignment = getAssignment(containerID);
    if (assignment == null ||
        assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      // PROMOTED is reached only after SCM observes the target as a normal
      // isDRReplica=false replica. The report handlers then let that same
      // replica report flow into normal ContainerManager processing, so read
      // pipelines should get it from ContainerManager#getContainerReplicas.
      return Collections.emptyList();
    }
    ContainerID id = ContainerID.valueOf(containerID);
    SCMDRProgressState progress = stateManager.getProgress(id);
    SCMDRProgressCheckpoint checkpoint = stateManager.getProgressCheckpoint(id);
    // candidateDatanodes is LinkedHashSet which preserves insertion order
    Set<DatanodeID> candidateDatanodes = new LinkedHashSet<>();
    Set<DatanodeID> excludedDatanodes = new HashSet<>();
    DatanodeID progressTarget = null;
    // We populate read candidates in order of progress state, progress checkpoint, and assignment
    if (progress != null) {
      progressTarget = datanodeId(progress.getTargetDatanodeUuid());
      addReadCandidate(candidateDatanodes, excludedDatanodes, progressTarget,
          progress.isUsableForRead());
    }
    if (checkpoint != null) {
      DatanodeID checkpointTarget =
          datanodeId(checkpoint.getTargetDatanodeUuid());
      if (!Objects.equals(progressTarget, checkpointTarget)) {
        addReadCandidate(candidateDatanodes, excludedDatanodes,
            checkpointTarget, checkpoint.isUsableForRead());
      }
    }
    addReadCandidate(candidateDatanodes, excludedDatanodes,
        assignment.getTargetDn().getID(), true);

    // We retrieve all the datanodes and only return the nodes that is not null
    List<DatanodeDetails> activeDatanodes = new ArrayList<>();
    for (DatanodeID candidate : candidateDatanodes) {
      if (excludedDatanodes.contains(candidate)) {
        continue;
      }
      DatanodeInfo datanodeInfo = nodeManager.getNode(candidate);
      if (datanodeInfo == null) {
        continue;
      }
      NodeStatus nodeStatus = datanodeInfo.getNodeStatus();
      if (nodeStatus != null && !nodeStatus.isDead()) {
        activeDatanodes.add(datanodeInfo);
      }
    }
    return activeDatanodes;
  }

  private void addReadCandidate(Set<DatanodeID> candidates,
      Set<DatanodeID> excluded, DatanodeID datanodeID, boolean usable) {
    if (datanodeID == null) {
      return;
    }
    if (usable) {
      if (!excluded.contains(datanodeID)) {
        candidates.add(datanodeID);
      }
    } else {
      candidates.remove(datanodeID);
      excluded.add(datanodeID);
    }
  }

  private DatanodeID datanodeId(String datanodeUuid) {
    if (StringUtils.isBlank(datanodeUuid)) {
      return null;
    }
    try {
      return DatanodeID.fromUuidString(datanodeUuid);
    } catch (IllegalArgumentException e) {
      LOG.warn("Ignoring invalid DR replica target datanode UUID {}",
          datanodeUuid, e);
      return null;
    }
  }

  private boolean isMatchingDrReplicaTargetReport(
      SCMDRReplicationAssignment assignment, DRReplicaReport report) {
    return report != null &&
        report.getAssignmentEpoch() == assignment.getAssignmentEpoch() &&
        report.getState() != ContainerReplicaProto.State.DELETED &&
        assignment.getTargetDn().getID().equals(
            report.getDatanode().getID());
  }

  private static DRReplicaDiagnostic diagnosticForDrReplicaReport(
      DatanodeDetails datanode, SCMDRReplicationAssignment assignment) {
    if (assignment == null) {
      return DRReplicaDiagnostic.STALE_NO_ASSIGNMENT;
    }
    if (!assignment.getTargetDn().getID().equals(datanode.getID())) {
      return DRReplicaDiagnostic.STALE_NON_TARGET;
    }
    if (assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      return DRReplicaDiagnostic.PROMOTED;
    }
    return DRReplicaDiagnostic.ACTIVE_TARGET;
  }

  private DRReplicaReport withCurrentDiagnostic(DRReplicaReport report) {
    SCMDRReplicationAssignment assignment = getAssignment(report.getContainerID());
    DRReplicaDiagnostic diagnostic = diagnosticForDrReplicaReport(
        report.getDatanode(), assignment, report.getAssignmentEpoch());
    return report.withDiagnostic(diagnostic);
  }

  private List<DRReplicaReport> getStaleDrReplicaReports() {
    return stateManager.getDrReplicaReports().stream()
        .map(this::withCurrentDiagnostic)
        .filter(report -> report.getDiagnostic() !=
            DRReplicaDiagnostic.ACTIVE_TARGET && report.getDiagnostic() !=
            DRReplicaDiagnostic.PROMOTED)
        .collect(Collectors.toList());
  }

  private int protectedOpenContainerCount() {
    return (int) stateManager.getDrReplicaReports().stream()
        .map(this::withCurrentDiagnostic)
        .filter(report -> report.getDiagnostic() ==
            DRReplicaDiagnostic.ACTIVE_TARGET)
        .filter(report -> {
          SCMDRReplicationAssignment assignment =
              getAssignment(report.getContainerID());
          return assignment != null && assignment.getState() ==
              SCMDRReplicationAssignment.State.OPEN;
        })
        .count();
  }

  private static DRReplicaDiagnostic diagnosticForDrReplicaReport(
      DatanodeDetails datanode, SCMDRReplicationAssignment assignment,
      long observedAssignmentEpoch) {
    if (assignment == null) {
      return DRReplicaDiagnostic.STALE_NO_ASSIGNMENT;
    }
    if (observedAssignmentEpoch != assignment.getAssignmentEpoch()) {
      return DRReplicaDiagnostic.STALE_OLD_ASSIGNMENT;
    }
    return diagnosticForDrReplicaReport(datanode, assignment);
  }

  /**
   * Advances an assignment when SCM observes the assigned target as a normal,
   * closed, caught-up replica.
   *
   * <p>This is the point where a promoted DR replica becomes visible to normal
   * container placement. SCM only promotes the assignment after the target DN
   * reports {@code isDRReplica=false}; until then the replica is still excluded
   * from normal healthy replica counts. Fallback full-copy assignments use this
   * confirmation after SCM has moved them to {@code FALLBACK_COPY_PENDING}.
   */
  private void handlePossiblePromotedReplica(
      DatanodeDetails datanode, ContainerInfo container,
      ContainerReplicaProto replica) {
    SCMDRReplicationAssignment assignment = getAssignment(container.getContainerID());
    if (assignment == null) {
      LOG.debug("Assignment is null for container {} report from DN {}", container.getContainerID(), datanode);
      return;
    }
    if (shouldSkipAssignmentCommands(assignment, container)) {
      return;
    }
    // This normal report has not yet been inserted into ContainerManager's replica set.
    if (config.isAssignmentAbandonEnabled() && isCompleteNormalReplicaInTargetDc(assignment, container,
        datanode, replica.getState(), replica.getBlockCommitSequenceId())) {
      return;
    }
    if (!isClosedCaughtUpTargetReport(assignment, datanode, container, replica,
        replica.getBlockCommitSequenceId())) {
      return;
    }

    if (assignment.getState() ==
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING) {
      SCMDRReplicationAssignment updated = transitionAssignment(
          container.getContainerID(),
          SCMDRReplicationAssignment.Event.TARGET_REPLICA_PROMOTED, 0L);
      sendSourceCleanupIfPromoted(updated);
      return;
    }
    // A matching drAssignmentEpoch is still required for promotion-derived completion
    // so SCM can distinguish the expected promoted target from an unrelated
    // normal replica. Fallback full-copy assignments intentionally complete
    // without a DR assignment epoch because normal container replication clears it.
    if (!hasMatchingDrAssignmentEpoch(assignment, replica)) {
      return;
    }
    if (assignment.getState() == SCMDRReplicationAssignment.State.PROMOTING) {
      SCMDRReplicationAssignment updated = transitionAssignment(
          container.getContainerID(),
          SCMDRReplicationAssignment.Event.TARGET_REPLICA_PROMOTED, 0L);
      sendSourceCleanupIfPromoted(updated);
    }
  }

  private boolean isClosedCaughtUpTargetReport(
      SCMDRReplicationAssignment assignment, DatanodeDetails datanode,
      ContainerInfo container, ContainerReplicaProto replica, long bcsId) {
    return assignment != null &&
        assignment.getTargetDn().getID().equals(datanode.getID()) &&
        container.getState() == HddsProtos.LifeCycleState.CLOSED &&
        replica.getState() == ContainerReplicaProto.State.CLOSED &&
        bcsId >= assignment.getSourceBlockCommitSequenceId();
  }

  private static boolean hasMatchingDrAssignmentEpoch(
      SCMDRReplicationAssignment assignment, ContainerReplicaProto replica) {
    return assignment != null && replica.hasDrAssignmentEpoch() &&
        replica.getDrAssignmentEpoch() == assignment.getAssignmentEpoch();
  }

  /**
   * Performs DR post-processing after normal container replica reconciliation.
   *
   * <p>The caller must provide the refreshed SCM container state. Keeping this
   * separate from replica pre-processing ensures that source lifecycle
   * transitions use the result of normal container management and that a
   * DR target report cannot independently advance the source assignment.
   *
   * @param container refreshed container state after normal report processing
   */
  public void handleSourceContainerState(ContainerInfo container) {
    if (!shouldRun()) {
      return;
    }
    SCMDRReplicationAssignment assignment = getAssignment(container.getContainerID());
    if (assignment == null || isAutoShadowed(assignment)) {
      return;
    }
    handleActiveSourceContainerState(container);
  }

  private void handleActiveSourceContainerState(ContainerInfo container) {
    if (!shouldRun()) {
      return;
    }
    SCMDRReplicationAssignment assignment =
        getAssignment(container.getContainerID());
    if (assignment == null || shouldSkipAssignmentCommands(assignment, container)) {
      return;
    }
    if (assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      // If the assignment is already PROMOTED, it will be handled by the reconciler
      // there is no need to do anything
      return;
    }

    long containerID = container.getContainerID();

    // Transition the assignment from OPEN -> CLOSED_CATCHING_UP only after SCM
    // has finalized the source container as CLOSED. QUASI_CLOSED containers that
    // can be closed should first complete the normal SCM close flow; stuck
    // QUASI_CLOSED containers are not promoted by DR because SCM does not have a
    // normal CLOSED container with a final source BCSID yet.
    if (assignment.getState() == SCMDRReplicationAssignment.State.OPEN &&
        container.getState() == HddsProtos.LifeCycleState.CLOSED &&
        container.getSequenceId() >= 0) {
      assignment = transitionAssignment(containerID,
          SCMDRReplicationAssignment.Event.SOURCE_CLOSED, container.getSequenceId());
    }

    // Source closure may find progress already caught up. Otherwise the next
    // accepted progress report performs the same promotion readiness check.
    maybeStartPromotion(assignment, System.currentTimeMillis());
  }

  private boolean isAutoShadowed(@Nullable SCMDRReplicationAssignment assignment) {
    return assignment != null && placementPolicy.isAutoShadowedMapping(assignment.getSourceDataCenter());
  }

  private boolean retryPromotionCommand(SCMDRReplicationAssignment assignment,
      long nowMillis, long actionTimerGeneration) {
    long containerID = assignment.getContainerID();
    if (assignment.getState() != SCMDRReplicationAssignment.State.PROMOTING) {
      containerActionTimers.clearPromotionCommandTime(containerID);
      return false;
    }
    if (containerActionTimers.shouldRetryPromotionCommand(containerID,
        nowMillis, config.getReconciliationInterval().toMillis())) {
      sendPromotionCommand(assignment, nowMillis, actionTimerGeneration);
      return true;
    }
    return false;
  }

  /**
   * Reconcile DR assignments. It iterates over all the DR assignments periodically and take necessary actions
   * (e.g. reissuing commands, transition assignments, etc).
   * <p>
   * Invariant: We should only trigger one command per assignment for each reconciliation loop
   * to prevent conflicting commands.
   * @param nowMillis current time
   */
  public void reconcileAssignments(long nowMillis) {
    long actionTimerGeneration = containerActionTimers.generation();
    if (!shouldRun()) {
      return;
    }
    Collection<SCMDRReplicationAssignment> assignments =
        stateManager.getAssignments();

    boolean reissuePending = shouldReissueAssignments();
    EnumMap<ReconciliationAction, Long> actions =
        new EnumMap<>(ReconciliationAction.class);
    int abandonAttempts = 0;
    int missingSourceContainers = 0;
    for (SCMDRReplicationAssignment assignment :
        assignmentsForReconciliation(assignments, reissuePending)) {
      ReconciliationAction reconciliationAction =
          reconcileAssignment(assignment, nowMillis, reissuePending,
              actionTimerGeneration, abandonAttempts);
      if (reconciliationAction == ReconciliationAction.ASSIGNMENT_ABANDONED ||
          reconciliationAction == ReconciliationAction.ASSIGNMENT_ABANDON_FAILED) {
        abandonAttempts++;
      } else if (reconciliationAction == ReconciliationAction.SOURCE_CONTAINER_MISSING) {
        missingSourceContainers++;
      }
      if (reconciliationAction != ReconciliationAction.NONE) {
        actions.merge(reconciliationAction, 1L, Long::sum);
      }
    }
    metrics.setMissingSourceContainerAssignmentCount(missingSourceContainers);
    staleReplicaCleanupHandler.retryAll(nowMillis);
    if (reissuePending) {
      disableAssignmentsReissue();
    }
    if (!actions.isEmpty()) {
      LOG.info("Reconciliation actions: {}", actions);
    }
    updateMetrics(stateManager.getAssignments(), nowMillis);
  }

  private boolean abandonAssignment(
      SCMDRReplicationAssignment assignment, long nowMillis) {
    try {
      ContainerInfo container = containerManager.getContainer(ContainerID.valueOf(assignment.getContainerID()));
      AssignmentAbandonResult result = evaluateAssignmentAbandon(assignment, container);
      if (!result.shouldAbandon() || !shouldRun() || !config.isAssignmentAbandonEnabled()) {
        return false;
      }
      SCMDRStaleReplicaCleanup cleanup = new SCMDRStaleReplicaCleanup(
          assignment.getContainerID(), assignment.getTargetDn(), assignment.getAssignmentEpoch(), 0L,
          SCMDRStaleReplicaCleanup.Reason.ABANDONED, nowMillis, nowMillis, 0L, result.getMessage());
      SCMDRProtocol.SCMDRStaleReplicaCleanupProto stored =
          stateManager.abandonAssignment(
              HddsProtos.ContainerID.newBuilder()
                  .setId(assignment.getContainerID()).build(),
              assignment.getAssignmentEpoch(), cleanup.toProtobuf());
      if (stored == null) {
        return false;
      }
      removeTargetAllocation(assignment);
      LOG.info("Abandoned DR assignment for container {} epoch {} state {} target {} message {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(), assignment.getState(),
          assignment.getTargetDn().getUuidString(), stored.getMessage());
      metrics.incrAssignmentAbandonCount();
      return true;
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to abandon DR assignment for container " +
              "{} epoch {}", assignment.getContainerID(),
          assignment.getAssignmentEpoch(), e);
      return false;
    }
  }

  /**
   * Evaluates whether an assignment can be abandoned and includes diagnostic
   * evidence when eligible. ContainerManager's replica set contains normal replicas only;
   * hidden DR replica reports cannot satisfy normal target-DC coverage.
   * The assignment's own target completes promotion or fallback copy instead of justifying abandonment.
   * Pending normal-replica deletion does not veto abandonment: removing the assignment
   * releases target-DC ownership so normal replication can repair placement.
   */
  private AssignmentAbandonResult evaluateAssignmentAbandon(SCMDRReplicationAssignment assignment,
      ContainerInfo container) throws ContainerNotFoundException {
    if (assignment.getState() == State.PROMOTED) {
      return AssignmentAbandonResult.NOT_ELIGIBLE;
    }
    if (container.getState() == HddsProtos.LifeCycleState.DELETED) {
      return new AssignmentAbandonResult(true, "Source container is DELETED");
    }
    if (container.getState() != HddsProtos.LifeCycleState.CLOSED ||
        container.getSequenceId() < 0 || StringUtils.isBlank(assignment.getTargetDataCenter())) {
      return AssignmentAbandonResult.NOT_ELIGIBLE;
    }
    for (ContainerReplica replica : containerManager.getContainerReplicas(container.containerID())) {
      DatanodeDetails datanode = replica.getDatanodeDetails();
      if (isCompleteNormalReplicaInTargetDc(assignment, container, datanode,
          replica.getState(), replica.getSequenceId())) {
        return new AssignmentAbandonResult(true,
            "Normal replication satisfies target DC " + assignment.getTargetDataCenter() +
                " on datanode " + datanode.getUuidString() + " at final BCSID " + container.getSequenceId());
      }
    }
    return AssignmentAbandonResult.NOT_ELIGIBLE;
  }

  private boolean isCompleteNormalReplicaInTargetDc(SCMDRReplicationAssignment assignment, ContainerInfo container,
      DatanodeDetails datanode, ContainerReplicaProto.State replicaState, Long sequenceId) {
    if (assignment.getTargetDn() != null && assignment.getTargetDn().getID().equals(datanode.getID())) {
      return false;
    }
    if (container.getState() != HddsProtos.LifeCycleState.CLOSED || container.getSequenceId() < 0 ||
        StringUtils.isBlank(assignment.getTargetDataCenter()) || replicaState != ContainerReplicaProto.State.CLOSED ||
        sequenceId == null || sequenceId < container.getSequenceId() ||
        !assignment.getTargetDataCenter().equals(placementPolicy.dataCenter(datanode))) {
      return false;
    }
    try {
      return NodeStatus.inServiceHealthy().equals(nodeManager.getNodeStatus(datanode));
    } catch (NodeNotFoundException e) {
      LOG.debug("Ignoring normal replica on unknown datanode {} for assignment {}", datanode, assignment);
      return false;
    }
  }

  private List<SCMDRReplicationAssignment> assignmentsForReconciliation(
      Collection<SCMDRReplicationAssignment> assignments,
      boolean reissuePending) {
    if (!reissuePending) {
      return new ArrayList<>(assignments);
    }
    return assignments.stream()
        .sorted(Comparator.comparingInt(SCMDRReplicationManager::reissuePriority)
            .thenComparingLong(SCMDRReplicationAssignment::getStateEnterTime)
            .thenComparingLong(SCMDRReplicationAssignment::getContainerID))
        .collect(Collectors.toList());
  }

  /**
   * Applies at most one reconciliation action for an assignment per pass.
   *
   * <p>This keeps background reconciliation predictable: an abandon operation,
   * persisted checkpoint transition, command retry, or promoted-assignment cleanup wins
   * the current pass and later actions wait for the next interval. Fallback may still skip
   * the empty cleanup state internally before sending a full-copy command, since
   * that does not issue multiple datanode commands.
   */
  private ReconciliationAction reconcileAssignment(
      SCMDRReplicationAssignment assignment, long nowMillis,
      boolean reissuePending, long actionTimerGeneration, int abandonAttempts) {
    if (config.isAssignmentAbandonEnabled() && assignment.getState() != State.PROMOTED) {
      try {
        ContainerInfo container = containerManager.getContainer(ContainerID.valueOf(assignment.getContainerID()));
        if (evaluateAssignmentAbandon(assignment, container).shouldAbandon()) {
          if (abandonAttempts >= config.getAssignmentAbandonLimit()) {
            return ReconciliationAction.NONE;
          }
          return abandonAssignment(assignment, nowMillis) ?
              ReconciliationAction.ASSIGNMENT_ABANDONED : ReconciliationAction.ASSIGNMENT_ABANDON_FAILED;
        }
      } catch (ContainerNotFoundException e) {
        LOG.warn("Suppressing DR reconciliation commands for assignment {} " +
            "because source container metadata is missing", assignment);
        return ReconciliationAction.SOURCE_CONTAINER_MISSING;
      }
    }
    if (assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED &&
        placementPolicy.isAutoShadowedMapping(assignment.getSourceDataCenter())) {
      return ReconciliationAction.NONE;
    }
    ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
    synchronized (targetAllocations) {
      if (reissuePending || targetAllocationsToRestore.containsKey(containerID)) {
        if (assignment.getState().isOpenOrClosedCatchingUp() ||
            assignment.getState() == State.FALLBACK_COPY_PENDING) {
          restoreTargetAllocation(assignment);
        } else {
          targetAllocationsToRestore.remove(containerID, assignment.getAssignmentEpoch());
        }
      }
    }
    if (reconcileAssignmentFromLatestProgressCheckpoint(assignment, nowMillis)) {
      LOG.debug("Reconciled durable checkpoint for assignment {}", assignment);
      return ReconciliationAction.CHECKPOINT_RECONCILED;
    }
    SCMDRReplicationAssignment current = getAssignment(assignment.getContainerID());
    if (current == null) {
      current = assignment;
    }
    ReconciliationAction reassignmentAction =
        maybeReassignUnresponsiveTarget(current, nowMillis,
            actionTimerGeneration);
    if (reassignmentAction != ReconciliationAction.NONE) {
      return reassignmentAction;
    }
    if (reissuePending && reissuePersistedAssignment(current, nowMillis,
        actionTimerGeneration)) {
      return ReconciliationAction.REISSUED;
    }
    if (retryPromotionCommand(current, nowMillis, actionTimerGeneration)) {
      LOG.info("Promotion retried for assignment {}", current);
      return ReconciliationAction.PROMOTION_RETRIED;
    }
    if (retryStartTargetContainerReplicationCommand(current, nowMillis,
        actionTimerGeneration)) {
      return ReconciliationAction.START_RETRIED;
    }
    if (retryFallbackCommand(current)) {
      LOG.info("Fallback retried for assignment {}", current);
      return ReconciliationAction.FALLBACK_RETRIED;
    }
    if (cleanupPromotedAssignment(nowMillis, current)) {
      LOG.info("Promoted assignment cleaned up for {}", current);
      return ReconciliationAction.PROMOTED_CLEANED_UP;
    }
    return ReconciliationAction.NONE;
  }

  /**
   * Replays lifecycle transitions that are implied by a durable checkpoint.
   *
   * <p>Checkpoint writes and assignment transitions are separate Ratis updates.
   * If SCM restarts after writing a durable checkpoint but before completing
   * the matching assignment transition, this reconciliation step resumes the
   * lifecycle from the checkpoint instead of waiting for another datanode
   * progress report.
   *
   * @return true if the checkpoint reconciliation dispatched a command that
   *         should not be retried again in the same reconciliation pass
   */
  private boolean reconcileAssignmentFromLatestProgressCheckpoint(
      SCMDRReplicationAssignment assignment, long nowMillis) {
    SCMDRProgressCheckpoint checkpoint = stateManager.getProgressCheckpoint(
        ContainerID.valueOf(assignment.getContainerID())
    );
    if (checkpoint == null) {
      LOG.debug("Progress checkpoint does not exist for assignment {}", assignment);
      return false;
    }
    if (checkpoint.getAssignmentEpoch() != assignment.getAssignmentEpoch()) {
      LOG.debug("Progress checkpoint epoch {} is not equal to epoch of assignment {}", checkpoint, assignment);
      return false;
    }

    if (checkpoint.getStatus() ==
            SCMDRProgressCheckpoint.Status.CAUGHT_UP_CLOSED) {
      return reconcileCaughtUpClosedCheckpoint(assignment, checkpoint, nowMillis);
    } else if (checkpoint.getStatus() == SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED) {
      return reconcileFallbackRequiredCheckpoint(assignment, checkpoint, nowMillis);
    }
    return false;
  }

  private static boolean isCurrentCheckpoint(
      SCMDRProgressCheckpoint checkpoint,
      SCMDRReplicationAssignment assignment) {
    return checkpoint != null && assignment != null &&
        checkpoint.getAssignmentEpoch() == assignment.getAssignmentEpoch();
  }

  /**
   * Reissues validation when a persisted checkpoint proves the target has
   * caught up to the final closed-source BCSID.
   */
  private boolean reconcileCaughtUpClosedCheckpoint(
      SCMDRReplicationAssignment assignment, SCMDRProgressCheckpoint checkpoint,
      long nowMillis) {
    if (assignment.getState() != SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP) {
      LOG.debug("No need to promote since replication assignment state is not " +
              "CLOSED_CATCHING_UP anymore for {}", assignment);
      return false;
    }
    if (checkpoint.getDurableBlockCommitSequenceId() <
        assignment.getSourceBlockCommitSequenceId()) {
      LOG.debug("The CAUGHT_UP_CLOSED checkpoint BCSID {} is less than " +
              "assignment BCSID {}",
          checkpoint.getDurableBlockCommitSequenceId(),
          assignment.getSourceBlockCommitSequenceId());
      return false;
    }
    LOG.debug("Starting validation for assignment {}", assignment);
    sendValidationCommand(assignment);
    return true;
  }

  /**
   * Starts fallback from a persisted checkpoint that proves incremental
   * streaming cannot continue.
   */
  private boolean reconcileFallbackRequiredCheckpoint(
      SCMDRReplicationAssignment assignment, SCMDRProgressCheckpoint checkpoint,
      long nowMillis) {
    if (!assignment.getState().isOpenOrClosedCatchingUp()) {
      return false;
    }
    return transitionToFallbackAndSchedule(assignment.getContainerID(),
        checkpoint.getSourceBlockCommitSequenceId(), nowMillis);
  }

  /**
   * Moves an OPEN or CLOSED_CATCHING_UP assignment into fallback and dispatches
   * the next command required by the resulting state.
   */
  private boolean transitionToFallbackAndSchedule(long containerID,
      long sourceBlockCommitSequenceId, long nowMillis) {
    SCMDRReplicationAssignment fallbackAssignment = transitionAssignment(
        containerID, SCMDRReplicationAssignment.Event.FALLBACK_REQUIRED,
        sourceBlockCommitSequenceId, nowMillis);
    return scheduleFallbackWork(fallbackAssignment);
  }

  /**
   * Dispatches fallback work after the assignment reaches
   * FALLBACK_COPY_PENDING.
   */
  private boolean scheduleFallbackWork(SCMDRReplicationAssignment fallbackAssignment) {
    if (fallbackAssignment == null ||
        fallbackAssignment.getState() !=
            SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING) {
      return false;
    }
    return sendFallbackCopyCommand(fallbackAssignment);
  }

  private boolean retryFallbackCommand(SCMDRReplicationAssignment assignment) {
    if (assignment.getState() ==
        SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING) {
      return sendFallbackCopyCommand(assignment);
    }
    return false;
  }

  /**
   * Resends the current fenced assignment when its target task may have been
   * lost, for example after a datanode restart.
   *
   * <p>This only updates the SCM-local command throttle. It deliberately leaves
   * assignment state, progress, and the unresponsive timeout unchanged so a
   * successful reassignment still takes precedence at its original deadline.
   */
  private boolean retryStartTargetContainerReplicationCommand(
      SCMDRReplicationAssignment assignment, long nowMillis,
      long actionTimerGeneration) {
    long containerID = assignment.getContainerID();
    if (placementPolicy.isAutoShadowedMapping(assignment.getSourceDataCenter())) {
      return false;
    }
    if (!isReassignable(assignment, assignment.getAssignmentEpoch())) {
      containerActionTimers.clearStartCommandTime(containerID);
      return false;
    }
    if (!isTargetWritable(assignment.getTargetDn())) {
      return false;
    }
    SCMDRProgressState progress = getProgress(containerID);
    long lastProgressTime = assignment.getStateEnterTime();
    if (progress != null &&
        progress.getAssignmentEpoch() == assignment.getAssignmentEpoch()) {
      lastProgressTime = Math.max(lastProgressTime, progress.getReportTime());
    }
    long retryIntervalMillis = config.getReconciliationInterval().toMillis();
    if (nowMillis - lastProgressTime < retryIntervalMillis ||
        !containerActionTimers.shouldRetryStartCommand(containerID, nowMillis,
            retryIntervalMillis)) {
      return false;
    }
    LOG.debug("Retrying DR target replication start for assignment {}",
        assignment);
    sendStartTargetContainerReplicationCommand(assignment, nowMillis,
        actionTimerGeneration);
    return true;
  }

  private boolean isTargetWritable(DatanodeDetails target) {
    try {
      NodeStatus status = nodeManager.getNodeStatus(target);
      return status != null && status.isNodeWritable();
    } catch (NodeNotFoundException ex) {
      return false;
    }
  }

  private static int reissuePriority(SCMDRReplicationAssignment assignment) {
    switch (assignment.getState()) {
    case FALLBACK_COPY_PENDING:
      return 0;
    case PROMOTING:
      return 1;
    case CLOSED_CATCHING_UP:
      return 2;
    case OPEN:
      return 3;
    default:
      return 4;
    }
  }

  private boolean reissuePersistedAssignment(
      SCMDRReplicationAssignment assignment, long nowMillis,
      long actionTimerGeneration) {
    if (placementPolicy.isAutoShadowedMapping(assignment.getSourceDataCenter())) {
      LOG.info("Skipping DR assignment reissue for container {} because source mapping {} is automatically shadowed.",
          assignment.getContainerID(), assignment.getSourceDataCenter());
      return false;
    }
    switch (assignment.getState()) {
    case OPEN:
    case CLOSED_CATCHING_UP:
      LOG.debug("Reissue StartTargetContainerReplicationCommand for assignment {}", assignment);
      sendStartTargetContainerReplicationCommand(assignment, nowMillis,
          actionTimerGeneration);
      return true;
    case FALLBACK_COPY_PENDING:
      LOG.debug("Reissue full-copy fallback for assignment {}", assignment);
      return sendFallbackCopyCommand(assignment);
    case PROMOTING:
      LOG.debug("Reissue DR promotion for assignment {}", assignment);
      sendPromotionCommand(assignment, nowMillis, actionTimerGeneration);
      return true;
    case PROMOTED:
      LOG.debug("No need to reissue commands for terminal assignment {}", assignment);
      return false;
    default:
      LOG.warn("Reissue encountered unhandled assignment with state {} {}", assignment.getState(), assignment);
      return false;
    }
  }

  private void sendStartTargetContainerReplicationCommand(
      SCMDRReplicationAssignment assignment, long nowMillis,
      long actionTimerGeneration) {
    if (isAutoShadowed(assignment) || shouldSkipAssignmentCommands(assignment)) {
      return;
    }
    LOG.debug("Sending DRStartTargetContainerReplicationCommand to target DN for assignment {}", assignment);
    commandSink.send(assignment.getTargetDn(),
        new DRStartTargetContainerReplicationCommand(
            assignment.getContainerID(), assignment.getSourceDns(),
            assignment.getTargetDn(), assignment.getAssignmentEpoch()));
    containerActionTimers.recordStartCommand(assignment.getContainerID(),
        nowMillis, actionTimerGeneration);
  }

  private synchronized void sendValidationCommand(
      SCMDRReplicationAssignment assignment) {
    if (!shouldRun() || isAutoShadowed(assignment) || shouldSkipAssignmentCommands(assignment)) {
      return;
    }
    DatanodeDetails source = selectValidationSource(assignment);
    if (source == null) {
      LOG.warn("Unable to validate DR container {} epoch {} because no " +
              "assigned source has a CLOSED replica at final BCSID {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(),
          assignment.getSourceBlockCommitSequenceId());
      return;
    }
    DRValidateTargetContainerCommand command =
        new DRValidateTargetContainerCommand(assignment.getContainerID(),
            assignment.getAssignmentEpoch(),
            assignment.getSourceBlockCommitSequenceId(), source,
            assignment.getTargetDn());
    LOG.debug("Sending DRValidateTargetContainerCommand to target DN for assignment {}", assignment);
    commandSink.send(assignment.getTargetDn(), command);
  }

  @Nullable
  private DatanodeDetails selectValidationSource(
      SCMDRReplicationAssignment assignment) {
    Set<ContainerReplica> replicas;
    try {
      replicas = containerManager.getContainerReplicas(
          ContainerID.valueOf(assignment.getContainerID()));
    } catch (ContainerNotFoundException e) {
      return null;
    }
    for (DatanodeDetails source : assignment.getSourceDns()) {
      boolean valid = replicas.stream().anyMatch(replica ->
          replica.getDatanodeDetails().getID().equals(source.getID()) &&
              replica.getState() == ContainerReplicaProto.State.CLOSED &&
              replica.getSequenceId() ==
                  assignment.getSourceBlockCommitSequenceId());
      if (valid) {
        return source;
      }
    }
    return null;
  }

  private void sendPromotionCommand(SCMDRReplicationAssignment assignment,
      long nowMillis, long actionTimerGeneration) {
    if (isAutoShadowed(assignment) || shouldSkipAssignmentCommands(assignment)) {
      return;
    }
    LOG.debug("Sending DRPromoteTargetContainerCommand to target DN for assignment {}", assignment);
    commandSink.send(assignment.getTargetDn(),
        new DRPromoteTargetContainerCommand(assignment.getContainerID(),
            assignment.getAssignmentEpoch(),
            assignment.getSourceBlockCommitSequenceId()));
    containerActionTimers.recordPromotionCommand(assignment.getContainerID(),
        nowMillis, actionTimerGeneration);
  }

  /**
   * Dispatches the next step of the full-copy fallback of a
   * FALLBACK_COPY_PENDING assignment.
   *
   * <p>Datanodes only support push replication. While the target still has a
   * hidden DR replica of the container, SCM sends
   * DRCleanupStaleTargetContainerCommand for the assignment epoch, which stops
   * the target DR task and deletes the partial DR replica. Once SCM has
   * observed that the partial replica is gone (the DELETED report sent by the
   * cleanup removes the DR replica report), SCM
   * pushes a full copy from a healthy closed source replica to the target with
   * a ReplicateContainerCommand. The pending ADD operation of that command
   * suppresses duplicate pushes until it completes or expires. The resulting
   * normal target replica completes the fallback in
   * {@link #handlePossiblePromotedReplica}.
   *
   * @return true if a datanode command was dispatched
   */
  private boolean sendFallbackCopyCommand(SCMDRReplicationAssignment assignment) {
    if (isAutoShadowed(assignment) || shouldSkipAssignmentCommands(assignment)) {
      return false;
    }
    List<DatanodeDetails> sources = selectFallbackSources(assignment);
    if (sources.isEmpty()) {
      LOG.debug("Skipping DR fallback copy for container {} epoch {} because no eligible CLOSED source is available",
          assignment.getContainerID(), assignment.getAssignmentEpoch());
      return false;
    }
    ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
    DatanodeDetails target = assignment.getTargetDn();
    DRReplicaReport partialReplica = stateManager.getDrReplicaReport(containerID, target);
    if (partialReplica != null && partialReplica.getState() != ContainerReplicaProto.State.DELETED) {
      LOG.debug("Sending DRCleanupStaleTargetContainerCommand to drop the partial DR replica on target {} "
          + "before the full-copy fallback of assignment {}", target, assignment);
      commandSink.send(target, new DRCleanupStaleTargetContainerCommand(assignment.getContainerID(),
          assignment.getAssignmentEpoch()));
      return true;
    }
    try {
      if (hasPendingAddOrReplica(containerID, target)) {
        LOG.debug("Full-copy fallback of assignment {} is already in progress", assignment);
        return false;
      }
      LOG.debug("Pushing a full copy of container {} from one of {} to DR target {} for assignment {}",
          containerID, sources, target, assignment);
      commandSink.sendReplicateContainerCommand(containerManager.getContainer(containerID), sources, target);
      return true;
    } catch (IOException e) {
      LOG.info("Unable to push a full copy of container {} to DR target {} for assignment {}: {}",
          containerID, target, assignment, e.getMessage());
      return false;
    }
  }

  private boolean hasPendingAddOrReplica(ContainerID containerID, DatanodeDetails target)
      throws ContainerNotFoundException {
    boolean pendingAdd = containerReplicaPendingOps.getPendingOps(containerID).stream()
        .anyMatch(op -> op.getOpType() == ContainerReplicaOp.PendingOpType.ADD &&
            op.getTarget().getID().equals(target.getID()));
    return pendingAdd || containerManager.getContainerReplicas(containerID).stream()
        .anyMatch(replica -> replica.getDatanodeDetails().getID().equals(target.getID()));
  }

  /**
   * Selects full-copy sources from SCM's current normal replica set on every
   * dispatch. Partial DR replicas are accounted separately from this set.
   * The persisted incremental sources and assignment epoch remain unchanged.
   */
  private List<DatanodeDetails> selectFallbackSources(SCMDRReplicationAssignment assignment) {
    ContainerID containerID = ContainerID.valueOf(assignment.getContainerID());
    ContainerInfo container;
    Set<ContainerReplica> replicas;
    try {
      container = containerManager.getContainer(containerID);
      if (container.getState() != HddsProtos.LifeCycleState.CLOSED || container.getSequenceId() < 0) {
        return Collections.emptyList();
      }
      replicas = containerManager.getContainerReplicas(containerID);
    } catch (ContainerNotFoundException e) {
      return Collections.emptyList();
    }
    long requiredBcsId = Math.max(container.getSequenceId(), assignment.getSourceBlockCommitSequenceId());
    Set<DatanodeID> pendingDeletion = containerReplicaPendingOps.getPendingOps(containerID).stream()
        .filter(op -> op.getOpType() == ContainerReplicaOp.PendingOpType.DELETE)
        .map(op -> op.getTarget().getID())
        .collect(Collectors.toSet());
    List<DatanodeDetails> sources = new ArrayList<>();
    for (ContainerReplica replica : replicas) {
      DatanodeDetails source = replica.getDatanodeDetails();
      if (replica.getState() != ContainerReplicaProto.State.CLOSED ||
          replica.getSequenceId() == null || replica.getSequenceId() < requiredBcsId ||
          source.getID().equals(assignment.getTargetDn().getID()) || pendingDeletion.contains(source.getID()) ||
          !assignment.getSourceDataCenter().equals(placementPolicy.dataCenter(source))) {
        continue;
      }
      try {
        NodeStatus status = nodeManager.getNodeStatus(source);
        if (status != null && status.isHealthy()) {
          sources.add(source);
        }
      } catch (NodeNotFoundException e) {
        LOG.debug("DR fallback source {} is not registered for container {}", source, containerID);
      }
    }
    return sources;
  }

  private void sendSourceCleanupIfPromoted(
      SCMDRReplicationAssignment assignment) {
    if (!shouldRun() ||
        assignment == null ||
        assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED ||
        assignment.getSourceBlockCommitSequenceId() <= 0) {
      return;
    }
    for (DatanodeDetails source : assignment.getSourceDns()) {
      LOG.debug("Sending DRCleanupSourceDeltasCommand to source DN {} for assignment {}", source, assignment);
      commandSink.send(source, new DRCleanupSourceDeltasCommand(
          assignment.getContainerID(), assignment.getAssignmentEpoch(),
          assignment.getSourceBlockCommitSequenceId()));
    }
  }

  private boolean shouldSkipAssignmentCommands(
      @Nullable SCMDRReplicationAssignment assignment) {
    return shouldSkipAssignmentCommands(assignment, null);
  }

  private boolean shouldSkipAssignmentCommands(
      @Nullable SCMDRReplicationAssignment assignment, @Nullable ContainerInfo container) {
    if (assignment == null) {
      return true;
    }
    if (!config.isAssignmentAbandonEnabled() ||
        assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      return false;
    }
    try {
      // Report callbacks supply their current container; progress and command paths reload it.
      if (container == null) {
        container = containerManager.getContainer(ContainerID.valueOf(assignment.getContainerID()));
      }
      return container == null || evaluateAssignmentAbandon(assignment, container).shouldAbandon();
    } catch (ContainerNotFoundException e) {
      LOG.warn("Suppressing DR commands for assignment {} because source " +
          "container metadata is missing", assignment);
      return true;
    }
  }

  private void sendCleanupStaleTargetContainerCommand(SCMDRReplicationAssignment assignment) {
    LOG.debug("Sending DRCleanupStaleTargetContainerCommand to target DN for assignment {}", assignment);
    commandSink.send(assignment.getTargetDn(),
            new DRCleanupStaleTargetContainerCommand(
                    assignment.getContainerID(), assignment.getAssignmentEpoch()));
  }

  private boolean cleanupPromotedAssignment(long nowMillis,
      SCMDRReplicationAssignment assignment) {
    long retentionMillis = config.getPromotedAssignmentRetention().toMillis();
    if (assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED ||
        nowMillis - assignment.getStateEnterTime() < retentionMillis) {
      return false;
    }
    return deleteAssignmentState(assignment);
  }

  private boolean deleteAssignmentState(SCMDRReplicationAssignment assignment) {
    long containerID = assignment.getContainerID();
    long epoch = assignment.getAssignmentEpoch();
    try {
      if (stateManager.deleteState(
          HddsProtos.ContainerID.newBuilder().setId(containerID).build(),
          epoch)) {
        removeTargetAllocation(assignment);
        containerActionTimers.clear(containerID);
        return true;
      }
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to cleanup promoted DR assignment for container {} " +
          "epoch {}", containerID, epoch, e);
    }
    return false;
  }

  /**
   * Add the DR replica in the normal target exclusions set.
   * <p>
   * Currently, the non-CONVERGED DR replica is not counted as part of the normal
   * Ozone container replica count. Therefore, the normal container placement
   * might replicate to the host DC while there is an active DR replication, which
   * is wasteful (since one of these 2 extra replicas need to be deleted in the future)
   * and can waste cross-DC bandwidth. Hence, we will disallow replication to the host DC
   * entirely while DR replication is ongoing.
   * <p>
   * Active DR assignments keep ownership of the target DC until convergence.
   * Reassignment and fallback handling should resolve unhealthy assignments;
   * normal placement should not place additional replicas in the target DC
   * while the assignment is still active.
   * <p>
   * When DR is disabled, only known DR target datanodes are excluded. Hidden
   * replica reports and persisted assignments or pending cleanup work still
   * indicate a possible container import conflict without requiring a DR state
   * change. Other datanodes in the host DC remain eligible for normal replication.
   * @param container Container
   * @param excludedNodes The current excluded nodes
   */
  public void addNormalReplicationTargetExclusions(ContainerInfo container,
      List<DatanodeDetails> excludedNodes) {
    ContainerID containerID = container.containerID();
    Set<DatanodeDetails> excludedDatanodes = new HashSet<>(excludedNodes);
    for (DRReplicaReport report : stateManager.getDrReplicaReports(containerID)) {
      if (report.getState() != ContainerReplicaProto.State.DELETED) {
        addExcludedNode(excludedNodes, excludedDatanodes, report.getDatanode());
      }
    }
    for (SCMDRStaleReplicaCleanup cleanup : stateManager.getStaleReplicaCleanups(containerID)) {
      addExcludedNode(excludedNodes, excludedDatanodes, cleanup.getStaleDatanode());
    }

    SCMDRReplicationAssignment assignment = getAssignment(container.getContainerID());
    if (assignment != null && assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED) {
      addExcludedNode(excludedNodes, excludedDatanodes, assignment.getTargetDn());
    }

    if (!isEnabled() || assignment == null ||
        assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED ||
        assignment.getTargetDataCenter().isEmpty()) {
      // Whole-DC ownership applies only to active mapped assignments while DR is enabled.
      return;
    }

    // Exclude all target DC nodes while DR owns the target DC. This can make
    // placement fail to find a target, which is the intended outcome when the
    // only remaining candidates are in the active DR target DC.
    Node targetDataCenter = targetDataCenterNode(assignment);
    for (DatanodeDetails datanode :
        nodeManager.getNodes(NodeStatus.inServiceHealthy())) {
      if (PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter(
          datanode, targetDataCenter)) {
        addExcludedNode(excludedNodes, excludedDatanodes, datanode);
      }
    }
  }

  private static void addExcludedNode(List<DatanodeDetails> excludedNodes,
      Set<DatanodeDetails> excludedDatanodes, DatanodeDetails datanode) {
    if (datanode != null && excludedDatanodes.add(datanode)) {
      excludedNodes.add(datanode);
    }
  }

  /**
   * Whether normal over-replication can delete a replica with DR awareness.
   * @param container Current container.
   * @param deleteTarget The datanode of the replica to delete.
   * @param placementAccepted Whether the placement without DR is accepted.
   * @return true if the replica can be deleted, false otherwise.
   */
  public boolean canDeleteReplica(ContainerInfo container,
      DatanodeDetails deleteTarget, boolean placementAccepted) {
    if (!isEnabled()) {
      return placementAccepted;
    }

    SCMDRReplicationAssignment assignment = getAssignment(container.getContainerID());

    if (assignment == null ||
        assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      // PROMOTED replica is a normal container replica, so we let the normal
      // container placement handle this. If the assignment does not exist
      // (i.e. the DR assignment has already been cleaned up), then we use the
      // normal container placement to handle this.
      return placementAccepted;
    }

    // If the assignment is not promoted, exclude the deletion if it is a DR replica
    // or still source DNs
    Node targetDataCenter = targetDataCenterNode(assignment);
    if (isAssignmentSource(assignment, deleteTarget) ||
        PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter(
            deleteTarget, targetDataCenter)) {
      return false;
    }

    return placementAccepted;
  }

  /**
   * Whether container balancer can move a normal replica with DR awareness.
   * @param container Current container.
   * @param source The datanode of the replica to move.
   * @param target The datanode to receive the moved replica.
   * @return true if the replica can be moved, false otherwise.
   */
  public boolean canMoveReplica(ContainerInfo container, DatanodeDetails source,
      DatanodeDetails target) {
    Objects.requireNonNull(container, "container");
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(target, "target");
    if (!isEnabled()) {
      return true;
    }

    SCMDRReplicationAssignment assignment =
        getAssignment(container.getContainerID());
    if (assignment == null ||
        assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED) {
      return true;
    }

    Node targetDataCenter = targetDataCenterNode(assignment);
    if (isAssignmentSource(assignment, source) ||
        PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter(
            source, targetDataCenter) ||
        PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter(
            target, targetDataCenter)) {
      return false;
    }

    return true;
  }

  public boolean shouldDeferBlockDeletion(ContainerInfo container) {
    if (!isEnabled()) {
      return false;
    }

    ReplicationConfig replicationConfig = container.getReplicationConfig();
    if (replicationConfig.getReplicationType() !=
        HddsProtos.ReplicationType.RATIS ||
        !RatisReplicationConfig.hasFactor(replicationConfig,
            HddsProtos.ReplicationFactor.THREE)) {
      return false;
    }

    SCMDRReplicationAssignment assignment =
        getAssignment(container.getContainerID());
    return assignment != null &&
        assignment.getState() != SCMDRReplicationAssignment.State.PROMOTED;
  }

  private static boolean isAssignmentSource(
      SCMDRReplicationAssignment assignment, DatanodeDetails datanode) {
    return assignment.getSourceDns().stream()
        .anyMatch(source -> source.getID().equals(datanode.getID()));
  }

  private SCMDRReplicationAssignment transitionAssignment(long containerID,
      SCMDRReplicationAssignment.Event event, long finalBcsId) {
    return transitionAssignment(containerID, event, finalBcsId, Time.now());
  }

  private SCMDRReplicationAssignment transitionAssignment(long containerID,
      SCMDRReplicationAssignment.Event event, long finalBcsId, long now) {
    if (!shouldRun()) {
      return getAssignment(containerID);
    }
    SCMDRReplicationAssignment current = getAssignment(containerID);
    if (current == null) {
      return null;
    }
    try {
      SCMDRProtocol.SCMDRReplicationAssignmentProto updated =
          stateManager.transitionAssignment(
          HddsProtos.ContainerID.newBuilder().setId(containerID).build(),
          current.getAssignmentEpoch(), toProtoEvent(event), now,
          finalBcsId);
      return updated == null ? null :
          SCMDRReplicationAssignment.fromProtobuf(updated);
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to persist DR assignment transition for container {} " +
          "event {}", containerID, event, e);
    }
    return current;
  }

  private Node targetDataCenterNode(
      SCMDRReplicationAssignment assignment) {
    NetworkTopology networkTopology =
        nodeManager.getClusterNetworkTopologyMap();
    return PlacementPolicyDataCenterAwareUtils
        .resolveDataCenterFromNetworkLocation(
            assignment.getTargetDn().getNetworkLocation(), networkTopology,
            PlacementPolicyDataCenterAwareUtils.getDataCenterLevel(
                networkTopology));
  }

  private long getRpoLagMillis(long containerID, long nowMillis) {
    SCMDRProgressState progress =
        stateManager.getProgress(ContainerID.valueOf(containerID));
    return getRpoLagMillis(progress, nowMillis);
  }

  private static long getRpoLagMillis(SCMDRProgressState progress,
      long nowMillis) {
    if (progress == null) {
      return -1L;
    }
    if (progress.getDurableBlockCommitSequenceId() >=
        progress.getSourceBlockCommitSequenceId()) {
      return 0L;
    }
    if (progress.getOldestUnrecoveredPutBlockTime() <= 0) {
      return -1L;
    }
    return Math.max(0L,
        nowMillis - progress.getOldestUnrecoveredPutBlockTime());
  }

  public SCMDRReport getReport(Long containerID) {
    SCMDRReplicationAssignment assignment = getAssignment(containerID);
    if (assignment == null) {
      return SCMDRReport.getEmptyReport(isEnabled());
    }
    long nowMillis = Time.now();
    ContainerID cid = ContainerID.valueOf(containerID);
    SCMDRProgressState progress = stateManager.getProgress(cid);
    SCMDRProgressCheckpoint checkpoint = stateManager.getProgressCheckpoint(cid);
    SCMDRReport.Entry checkpointEntry = isCurrentCheckpoint(checkpoint,
        assignment) ? reportEntry(checkpoint, assignment, nowMillis) : null;
    SCMDRReport.Entry entry;
    if (progress != null && !shouldPreserveCheckpointEntry(checkpointEntry, progress)) {
      entry = reportEntry(progress, assignment, nowMillis);
    } else if (checkpointEntry != null) {
      entry = checkpointEntry;
    } else {
      entry = reportEntry(assignment);
    }
    List<SCMDRReport.Entry> warningContainerSample =
        entry.getRpoState() == RPOState.WARNING ?
            Collections.singletonList(entry) : Collections.emptyList();
    List<SCMDRReport.Entry> criticalContainerSample =
        entry.getRpoState() == RPOState.CRITICAL ?
            Collections.singletonList(entry) : Collections.emptyList();
    return new SCMDRReport(isEnabled(), entry.getRpoLagMillis(),
            entry.getRpoState() == RPOState.WARNING ? 1 : 0,
            entry.getRpoState() == RPOState.CRITICAL ? 1 : 0,
            0, 0, 0,
            assignment.getState() == SCMDRReplicationAssignment.State.OPEN ? 1 : 0,
            assignment.getState() == SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP ? 1 : 0,
            assignment.getState() == SCMDRReplicationAssignment.State.PROMOTING ? 1 : 0,
            assignment.getState() == SCMDRReplicationAssignment.State.PROMOTED ? 1 : 0,
            assignment.getState() == SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING ? 1 : 0,
            0, Collections.singletonList(entry),
            warningContainerSample, criticalContainerSample,
            Collections.emptyList());
  }

  public SCMDRReport getReport(int topN, int staleReplicaLimit,
      int sampleLimit, long nowMillis, ReportFilter filter,
      Set<SCMDRReplicationAssignment.State> states) {
    Collection<SCMDRReplicationAssignment> assignments = getAssignments();
    Map<SCMDRReplicationAssignment.State, Integer> lifecycleCounts = new HashMap<>();
    // First, go through all the SCM DR assignments and initialize the report with the default value
    // If there is only a DR assignment, but there is no checkpoint, we will mark the RPOState as UNKNOWN
    // (as well as other RPO related information)
    for (SCMDRReplicationAssignment assignment : assignments) {
      lifecycleCounts.merge(assignment.getState(), 1, Integer::sum);
    }
    Map<Long, SCMDRReport.Entry> entriesByContainer = reportEntries(assignments, nowMillis);
    ReportMetrics reportMetrics = reportMetrics(entriesByContainer, assignments);

    List<SCMDRReport.Entry> topLaggingContainers =
        entriesByContainer.values().stream()
        .filter(entry -> shouldIncludeReportEntry(entry, filter, states))
        .sorted(Comparator
            .comparingInt(SCMDRReplicationManager::reportSeverity)
            .thenComparingLong(SCMDRReport.Entry::getStateEnterTime)
            .thenComparingLong(SCMDRReport.Entry::getContainerID))
        .limit(topN)
        .collect(Collectors.toList());
    List<SCMDRReport.Entry> warningContainerSample =
        containerSample(entriesByContainer.values(), RPOState.WARNING, sampleLimit);
    List<SCMDRReport.Entry> criticalContainerSample =
        containerSample(entriesByContainer.values(), RPOState.CRITICAL, sampleLimit);
    List<DRReplicaReport> staleDrOnlyReplicas = getStaleDrReplicaReports();
    int deletionPendingCount = stateManager.getStaleReplicaCleanups().size();
    return new SCMDRReport(isEnabled(), reportMetrics.maxRpoLagMillis,
        reportMetrics.warningCount, reportMetrics.criticalCount,
        reportMetrics.protectedOpenContainerCount,
        reportMetrics.promotionPendingCount, deletionPendingCount,
        lifecycleCount(lifecycleCounts, SCMDRReplicationAssignment.State.OPEN),
        lifecycleCount(lifecycleCounts,
            SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP),
        lifecycleCount(lifecycleCounts,
            SCMDRReplicationAssignment.State.PROMOTING),
        lifecycleCount(lifecycleCounts,
            SCMDRReplicationAssignment.State.PROMOTED),
        lifecycleCount(lifecycleCounts,
            SCMDRReplicationAssignment.State.FALLBACK_COPY_PENDING),
        staleDrOnlyReplicas.size(), topLaggingContainers, warningContainerSample,
        criticalContainerSample,
        staleDrOnlyReplicas.stream()
            .sorted(Comparator.comparingLong(DRReplicaReport::getContainerID)
                .thenComparing(report -> report.getDatanode().getUuidString())
                .thenComparingLong(DRReplicaReport::getAssignmentEpoch))
            .limit(staleReplicaLimit)
            .collect(Collectors.toList()));
  }

  private static List<SCMDRReport.Entry> containerSample(
      Collection<SCMDRReport.Entry> entries, RPOState rpoState,
      int sampleLimit) {
    return entries.stream()
        .filter(entry -> entry.getRpoState() == rpoState)
        .sorted(Comparator.comparingLong(SCMDRReport.Entry::getRpoLagMillis)
            .reversed()
            .thenComparingLong(SCMDRReport.Entry::getContainerID))
        .limit(sampleLimit)
        .collect(Collectors.toList());
  }

  private void updateMetrics(Collection<SCMDRReplicationAssignment> assignments,
      long nowMillis) {
    if (!shouldRun()) {
      return;
    }
    Collection<SCMDRProgressCheckpoint> checkpoints =
        stateManager.getProgressCheckpoints();
    Collection<SCMDRProgressState> progressStates =
        stateManager.getProgressStates();
    MetricCounts metricCounts = new MetricCounts();
    Map<Long, SCMDRReport.Entry> entriesByContainer = reportEntries(
        assignments, checkpoints, progressStates, nowMillis, metricCounts);
    ReportMetrics reportMetrics = reportMetrics(entriesByContainer,
        metricCounts);
    // Metric races are preferable to blocking an SCM status transition.
    if (!shouldRun()) {
      return;
    }
    metrics.setMetrics(reportMetrics.maxRpoLagMillis,
        reportMetrics.warningCount, reportMetrics.criticalCount,
        reportMetrics.protectedOpenContainerCount,
        reportMetrics.promotionPendingCount,
        stateManager.getStaleReplicaCleanups().size());
    metrics.setServiceStatus(isEnabled(), true);
    metrics.setAbnormalStatus(reportMetrics.unknownRpoContainerCount,
        reportMetrics.missingProgressContainerCount);
    metrics.setLifecycleStatus(reportMetrics.openAssignmentCount,
        reportMetrics.closedCatchingUpAssignmentCount,
        reportMetrics.promotingAssignmentCount,
        reportMetrics.promotedAssignmentCount,
        reportMetrics.fallbackCopyPendingAssignmentCount);
    metrics.setReassignmentBlockedStatus(
        reportMetrics.reassignmentBlockedNoCleanTargetCount,
        reportMetrics.reassignmentBlockedMaxAttemptsCount);
  }

  private void clearReplicationMetrics() {
    metrics.clearReplicationMetrics();
    metrics.setServiceStatus(isEnabled(), false);
  }

  private void publishServiceStatus() {
    metrics.setServiceStatus(isEnabled(), shouldRun());
  }

  private Map<Long, SCMDRReport.Entry> reportEntries(
      Collection<SCMDRReplicationAssignment> assignments, long nowMillis) {
    return reportEntries(assignments, stateManager.getProgressCheckpoints(),
        stateManager.getProgressStates(), nowMillis, null);
  }

  private Map<Long, SCMDRReport.Entry> reportEntries(
      Collection<SCMDRReplicationAssignment> assignments,
      Collection<SCMDRProgressCheckpoint> checkpoints,
      Collection<SCMDRProgressState> progressStates, long nowMillis,
      MetricCounts metricCounts) {
    Map<Long, SCMDRReport.Entry> entriesByContainer = new HashMap<>();
    Map<Long, SCMDRReplicationAssignment> assignmentsByID = new HashMap<>();
    for (SCMDRReplicationAssignment assignment : assignments) {
      assignmentsByID.put(assignment.getContainerID(), assignment);
      entriesByContainer.put(assignment.getContainerID(),
          reportEntry(assignment));
      if (metricCounts != null) {
        metricCounts.recordAssignment(assignment);
      }
    }
    for (SCMDRProgressCheckpoint checkpoint : checkpoints) {
      SCMDRReplicationAssignment assignment =
          assignmentsByID.get(checkpoint.getContainerID());
      if (!isCurrentCheckpoint(checkpoint, assignment)) {
        continue;
      }
      SCMDRReport.Entry entry = reportEntry(checkpoint, assignment, nowMillis);
      entriesByContainer.put(checkpoint.getContainerID(), entry);
      if (metricCounts != null) {
        metricCounts.recordReassignmentBlocker(assignment, checkpoint);
      }
    }
    for (SCMDRProgressState progress : progressStates) {
      SCMDRReport.Entry checkpointEntry =
          entriesByContainer.get(progress.getContainerID());
      SCMDRReplicationAssignment assignment =
          assignmentsByID.get(progress.getContainerID());
      if (metricCounts != null) {
        metricCounts.recordProgress(assignment, progress);
      }
      if (shouldPreserveCheckpointEntry(checkpointEntry, progress)) {
        continue;
      }
      long lagMillis = getRpoLagMillis(progress, nowMillis);
      RPOState state = getRpoState(lagMillis);
      if (assignment == null) {
        assignment = getAssignment(progress.getContainerID());
      }
      entriesByContainer.put(progress.getContainerID(),
          reportEntry(progress, assignment, lagMillis, state));
    }
    return entriesByContainer;
  }

  private ReportMetrics reportMetrics(
      Map<Long, SCMDRReport.Entry> entriesByContainer,
      Collection<SCMDRReplicationAssignment> assignments) {
    long maxRpoLagMillis = 0L;
    int warningCount = 0;
    int criticalCount = 0;
    for (SCMDRReport.Entry entry : entriesByContainer.values()) {
      maxRpoLagMillis = Math.max(maxRpoLagMillis,
          Math.max(0L, entry.getRpoLagMillis()));
      if (entry.getRpoState() == RPOState.CRITICAL) {
        criticalCount++;
      } else if (entry.getRpoState() == RPOState.WARNING) {
        warningCount++;
      }
    }
    return new ReportMetrics(maxRpoLagMillis, warningCount, criticalCount,
        protectedOpenContainerCount(),
        promotionPendingCount(assignments));
  }

  private ReportMetrics reportMetrics(
      Map<Long, SCMDRReport.Entry> entriesByContainer,
      MetricCounts metricCounts) {
    long maxRpoLagMillis = 0L;
    int warningCount = 0;
    int criticalCount = 0;
    int unknownRpoContainerCount = 0;
    for (SCMDRReport.Entry entry : entriesByContainer.values()) {
      maxRpoLagMillis = Math.max(maxRpoLagMillis,
          Math.max(0L, entry.getRpoLagMillis()));
      if (entry.getRpoState() == RPOState.CRITICAL) {
        criticalCount++;
      } else if (entry.getRpoState() == RPOState.WARNING) {
        warningCount++;
      } else if (entry.getRpoState() == RPOState.UNKNOWN) {
        unknownRpoContainerCount++;
      }
    }
    return new ReportMetrics(maxRpoLagMillis, warningCount, criticalCount,
        protectedOpenContainerCount(),
        metricCounts.promotionPendingCount, unknownRpoContainerCount,
        metricCounts.missingProgressContainerCount,
        metricCounts.openAssignmentCount,
        metricCounts.closedCatchingUpAssignmentCount,
        metricCounts.promotingAssignmentCount,
        metricCounts.promotedAssignmentCount,
        metricCounts.fallbackCopyPendingAssignmentCount,
        metricCounts.reassignmentBlockedNoCleanTargetCount,
        metricCounts.reassignmentBlockedMaxAttemptsCount);
  }

  private static final class ReportMetrics {
    private final long maxRpoLagMillis;
    private final int warningCount;
    private final int criticalCount;
    private final int protectedOpenContainerCount;
    private final int promotionPendingCount;
    private final int unknownRpoContainerCount;
    private final int missingProgressContainerCount;
    private final int openAssignmentCount;
    private final int closedCatchingUpAssignmentCount;
    private final int promotingAssignmentCount;
    private final int promotedAssignmentCount;
    private final int fallbackCopyPendingAssignmentCount;
    private final int reassignmentBlockedNoCleanTargetCount;
    private final int reassignmentBlockedMaxAttemptsCount;

    private ReportMetrics(long maxRpoLagMillis, int warningCount,
        int criticalCount, int protectedOpenContainerCount,
        int promotionPendingCount) {
      this(maxRpoLagMillis, warningCount, criticalCount,
          protectedOpenContainerCount, promotionPendingCount, 0, 0, 0, 0, 0,
          0, 0, 0, 0);
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private ReportMetrics(long maxRpoLagMillis, int warningCount,
        int criticalCount, int protectedOpenContainerCount,
        int promotionPendingCount, int unknownRpoContainerCount,
        int missingProgressContainerCount, int openAssignmentCount,
        int closedCatchingUpAssignmentCount, int promotingAssignmentCount,
        int promotedAssignmentCount,
        int fallbackCopyPendingAssignmentCount,
        int reassignmentBlockedNoCleanTargetCount,
        int reassignmentBlockedMaxAttemptsCount) {
      this.maxRpoLagMillis = maxRpoLagMillis;
      this.warningCount = warningCount;
      this.criticalCount = criticalCount;
      this.protectedOpenContainerCount = protectedOpenContainerCount;
      this.promotionPendingCount = promotionPendingCount;
      this.unknownRpoContainerCount = unknownRpoContainerCount;
      this.missingProgressContainerCount = missingProgressContainerCount;
      this.openAssignmentCount = openAssignmentCount;
      this.closedCatchingUpAssignmentCount =
          closedCatchingUpAssignmentCount;
      this.promotingAssignmentCount = promotingAssignmentCount;
      this.promotedAssignmentCount = promotedAssignmentCount;
      this.fallbackCopyPendingAssignmentCount =
          fallbackCopyPendingAssignmentCount;
      this.reassignmentBlockedNoCleanTargetCount =
          reassignmentBlockedNoCleanTargetCount;
      this.reassignmentBlockedMaxAttemptsCount =
          reassignmentBlockedMaxAttemptsCount;
    }
  }

  private static final class MetricCounts {
    private int promotionPendingCount;
    private int missingProgressContainerCount;
    private int openAssignmentCount;
    private int closedCatchingUpAssignmentCount;
    private int promotingAssignmentCount;
    private int promotedAssignmentCount;
    private int fallbackCopyPendingAssignmentCount;
    private int reassignmentBlockedNoCleanTargetCount;
    private int reassignmentBlockedMaxAttemptsCount;

    private MetricCounts() {
    }

    private void recordAssignment(SCMDRReplicationAssignment assignment) {
      switch (assignment.getState()) {
      case OPEN:
        openAssignmentCount++;
        break;
      case CLOSED_CATCHING_UP:
        closedCatchingUpAssignmentCount++;
        promotionPendingCount++;
        break;
      case PROMOTING:
        promotingAssignmentCount++;
        promotionPendingCount++;
        break;
      case PROMOTED:
        promotedAssignmentCount++;
        break;
      case FALLBACK_COPY_PENDING:
        fallbackCopyPendingAssignmentCount++;
        break;
      default:
        break;
      }
      if (isStreaming(assignment)) {
        missingProgressContainerCount++;
      }
    }

    private void recordProgress(SCMDRReplicationAssignment assignment,
        SCMDRProgressState progress) {
      if (isStreaming(assignment) &&
          progress.getAssignmentEpoch() == assignment.getAssignmentEpoch()) {
        missingProgressContainerCount--;
      }
    }

    private void recordReassignmentBlocker(
        SCMDRReplicationAssignment assignment,
        SCMDRProgressCheckpoint checkpoint) {
      if (assignment == null || assignment.getAssignmentEpoch() !=
          checkpoint.getAssignmentEpoch()) {
        return;
      }
      if (checkpoint.getFailureCode() == SCMDRProgressCheckpoint.FailureCode
          .REASSIGNMENT_BLOCKED_NO_CLEAN_TARGET) {
        reassignmentBlockedNoCleanTargetCount++;
      } else if (checkpoint.getFailureCode() ==
          SCMDRProgressCheckpoint.FailureCode
              .REASSIGNMENT_BLOCKED_MAX_ATTEMPTS) {
        reassignmentBlockedMaxAttemptsCount++;
      }
    }

    private static boolean isStreaming(
        SCMDRReplicationAssignment assignment) {
      return assignment != null &&
          (assignment.getState() == SCMDRReplicationAssignment.State.OPEN ||
              assignment.getState() ==
                  SCMDRReplicationAssignment.State.CLOSED_CATCHING_UP);
    }
  }

  private static boolean shouldPreserveCheckpointEntry(
      SCMDRReport.Entry checkpointEntry, SCMDRProgressState progress) {
    if (checkpointEntry == null || progress == null) {
      return false;
    }
    String failureCode = checkpointEntry.getFailureCode();
    return failureCode != null &&
        failureCode.startsWith("REASSIGNMENT_BLOCKED_") &&
        progress.getReportTime() <= checkpointEntry.getLastProgressReportTime();
  }

  private Collection<SCMDRReplicationAssignment> getAssignments() {
    return stateManager.getAssignments();
  }

  private static int lifecycleCount(
      Map<SCMDRReplicationAssignment.State, Integer> lifecycleCounts,
      SCMDRReplicationAssignment.State state) {
    return lifecycleCounts.getOrDefault(state, 0);
  }

  private static boolean shouldIncludeReportEntry(SCMDRReport.Entry entry,
      ReportFilter filter, Set<SCMDRReplicationAssignment.State> states) {
    SCMDRReplicationAssignment.State lifecycleState =
        parseLifecycleState(entry.getLifecycleState());
    if (lifecycleState == null) {
      return filter == ReportFilter.ACTIVE || filter == ReportFilter.ALL;
    }
    switch (filter) {
    case ACTIVE:
      return lifecycleState != SCMDRReplicationAssignment.State.PROMOTED;
    case PROMOTED:
      return lifecycleState == SCMDRReplicationAssignment.State.PROMOTED;
    case STATES:
      return states.contains(lifecycleState);
    case ALL:
    default:
      return true;
    }
  }

  private static SCMDRReplicationAssignment.State parseLifecycleState(
      String lifecycleState) {
    if (lifecycleState == null || lifecycleState.isEmpty()) {
      return null;
    }
    return SCMDRReplicationAssignment.State.valueOf(lifecycleState);
  }

  private static int reportSeverity(SCMDRReport.Entry entry) {
    switch (entry.getRpoState()) {
    case CRITICAL:
      return 0;
    case WARNING:
      return 1;
    case UNKNOWN:
      return 2;
    case OK:
    default:
      return 3;
    }
  }

  private static SCMDRReport.Entry reportEntry(
      SCMDRReplicationAssignment assignment) {
    return new SCMDRReport.Entry.Builder(assignment.getContainerID())
        .setAssignment(assignment)
        .build();
  }

  private SCMDRReport.Entry reportEntry(SCMDRProgressCheckpoint checkpoint,
      SCMDRReplicationAssignment assignment, long nowMillis) {
    long lagMillis = getRpoLagMillis(checkpoint, nowMillis);
    return new SCMDRReport.Entry.Builder(checkpoint.getContainerID())
        .setAssignment(assignment)
        .setCheckpoint(checkpoint, lagMillis, getRpoState(lagMillis))
        .build();
  }

  private SCMDRReport.Entry reportEntry(SCMDRProgressState progress,
      SCMDRReplicationAssignment assignment, long nowMillis) {
    long lagMillis = getRpoLagMillis(progress, nowMillis);
    return reportEntry(progress, assignment, lagMillis, getRpoState(lagMillis));
  }

  private static SCMDRReport.Entry reportEntry(SCMDRProgressState progress,
      SCMDRReplicationAssignment assignment, long lagMillis, RPOState state) {
    return new SCMDRReport.Entry.Builder(progress.getContainerID())
        .setAssignment(assignment)
        .setProgress(progress, lagMillis, state)
        .build();
  }

  private long getRpoLagMillis(SCMDRProgressCheckpoint checkpoint,
      long nowMillis) {
    if (checkpoint.getDurableBlockCommitSequenceId() >=
        checkpoint.getSourceBlockCommitSequenceId()) {
      return 0L;
    }
    if (checkpoint.getOldestUnrecoveredPutBlockTime() <= 0) {
      return -1L;
    }
    return Math.max(0L,
        nowMillis - checkpoint.getOldestUnrecoveredPutBlockTime());
  }

  private RPOState getRpoState(long lagMillis) {
    if (lagMillis < 0) {
      return RPOState.UNKNOWN;
    }
    if (lagMillis >= config.getRpoCriticalThreshold().toMillis()) {
      return RPOState.CRITICAL;
    }
    if (lagMillis >= config.getRpoWarningThreshold().toMillis()) {
      return RPOState.WARNING;
    }
    return RPOState.OK;
  }

  private RPOState getRpoState(long containerID, long nowMillis) {
    long lagMillis = getRpoLagMillis(containerID, nowMillis);
    return getRpoState(lagMillis);
  }

  private static int promotionPendingCount(
      Collection<SCMDRReplicationAssignment> assignments) {
    int count = 0;
    for (SCMDRReplicationAssignment assignment : assignments) {
      if (assignment.getState().isClosedCatchingUpOrPromoting()) {
        count++;
      }
    }
    return count;
  }

  private boolean shouldCheckpoint(SCMDRProgressState progress, long nowMillis,
      SCMDRProgressCheckpoint existingCheckpoint) {
    if (shouldCheckpointDurableStatus(progress, existingCheckpoint)) {
      return true;
    }
    long lastCheckpointTime = progress.getLastCheckpointTime();
    return lastCheckpointTime == 0L ||
        nowMillis - lastCheckpointTime >=
            config.getProgressCheckpointInterval().toMillis();
  }

  private boolean shouldCheckpointDurableStatus(SCMDRProgressState progress,
      SCMDRProgressCheckpoint existingCheckpoint) {
    // These statuses represent lifecycle-significant evidence that must be
    // replayable after SCM restart. Other accepted progress reports stay in the
    // volatile map until the coarse checkpoint interval persists a snapshot.
    SCMDRProgressCheckpoint.Status status = toDurableCheckpointStatus(
        progress.getStatus());
    if (status == null) {
      return false;
    }
    if (existingCheckpoint == null ||
        existingCheckpoint.getAssignmentEpoch() != progress.getAssignmentEpoch()) {
      return true;
    }
    return existingCheckpoint.getStatus() != status ||
        existingCheckpoint.getDurableBlockCommitSequenceId() <
            progress.getDurableBlockCommitSequenceId();
  }

  private static SCMDRProgressCheckpoint.Status toDurableCheckpointStatus(
      DRContainerReplicationReportProto.Status status) {
    if (status == DRContainerReplicationReportProto.Status.CAUGHT_UP_CLOSED) {
      return SCMDRProgressCheckpoint.Status.CAUGHT_UP_CLOSED;
    }
    if (status == DRContainerReplicationReportProto.Status.FALLBACK_REQUIRED) {
      return SCMDRProgressCheckpoint.Status.FALLBACK_REQUIRED;
    }
    if (status ==
        DRContainerReplicationReportProto.Status.REASSIGNMENT_REQUIRED) {
      return SCMDRProgressCheckpoint.Status.REASSIGNMENT_REQUIRED;
    }
    return null;
  }

  /**
   * Dispatches DR commands to datanodes.
   */
  public interface CommandSink {
    void send(DatanodeDetails target, SCMCommand<?> command);

    /**
     * Pushes a full copy of the container from one of the sources to the
     * target with a ReplicateContainerCommand. SCM tracks it as a pending ADD
     * operation of the target; this default implementation only sends the
     * command to the first source.
     */
    default void sendReplicateContainerCommand(ContainerInfo container, List<DatanodeDetails> sources,
        DatanodeDetails target) throws IOException {
      send(sources.get(0), ReplicateContainerCommand.toTarget(container.getContainerID(), target,
          HDDSVersion.DEFAULT_VERSION));
    }
  }

  /**
   * Allocates globally fenced DR assignment epochs.
   */
  public interface EpochProvider {
    long nextEpoch() throws IOException;
  }

  private SCMDRReplicationAssignment persistAssignmentIfAbsent(
      SCMDRReplicationAssignment assignment) {
    try {
      SCMDRProtocol.SCMDRReplicationAssignmentProto stored =
          stateManager.putAssignmentIfAbsent(assignment.toProtobuf());
      return stored == null ? null :
          SCMDRReplicationAssignment.fromProtobuf(stored);
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to persist new DR assignment for container {} epoch {}",
          assignment.getContainerID(), assignment.getAssignmentEpoch(), e);
      return null;
    }
  }

  private void persistProgressCheckpoint(SCMDRProgressState progress, long nowMillis) {
    SCMDRProgressCheckpoint checkpoint = SCMDRProgressCheckpoint.fromProgress(
        progress, nowMillis, nowMillis);
    try {
      stateManager.putProgressCheckpoint(checkpoint.toProtobuf());
    } catch (IOException | RuntimeException e) {
      LOG.warn("Unable to persist DR progress checkpoint for container {} " +
              "epoch {}", progress.getContainerID(),
          progress.getAssignmentEpoch(), e);
    }
  }

  private long durableBlockCommitSequenceId(long containerID,
      SCMDRReplicationAssignment assignment) {
    SCMDRProgressState progress = getProgress(containerID);
    if (progress != null &&
        progress.getAssignmentEpoch() == assignment.getAssignmentEpoch()) {
      return progress.getDurableBlockCommitSequenceId();
    }
    SCMDRProgressCheckpoint checkpoint =
        stateManager.getProgressCheckpoint(ContainerID.valueOf(containerID));
    if (checkpoint != null &&
        checkpoint.getAssignmentEpoch() == assignment.getAssignmentEpoch()) {
      return checkpoint.getDurableBlockCommitSequenceId();
    }
    return -1L;
  }

  private SCMDRProtocol.SCMDRReplicationAssignmentProto.Event toProtoEvent(
      SCMDRReplicationAssignment.Event event) {
    return SCMDRProtocol.SCMDRReplicationAssignmentProto.Event.valueOf(
        event.name());
  }

  /**
   * SCM-local, non-persistent timing hints for per-container command retries,
   * reassignment cooldowns, and locally observed missing progress.
   *
   * <p>These timers are not durable DR assignment state. They only throttle
   * repeated SCM actions on the current process and may be rebuilt after SCM
   * restart or leadership change.
   */
  private static final class ContainerActionTimers {
    /**
     * Incremented before clearing so timer updates started by an earlier
     * service lifecycle cannot restore entries after the clear.
     */
    // Guarded by this.
    private long generation;
    private final Map<Long, Long> lastPromotionCommandTimeByContainer =
        new ConcurrentHashMap<>();
    private final Map<Long, Long> lastStartCommandTimeByContainer =
        new ConcurrentHashMap<>();
    private final Map<Long, Long> lastReassignmentTimeByContainer =
        new ConcurrentHashMap<>();
    private final Map<Long, Long> missingProgressStartTimeByContainer =
        new ConcurrentHashMap<>();
    private final Map<Long, TargetUnhealthyTimer> targetUnhealthyTimerByContainer =
        new ConcurrentHashMap<>();

    private synchronized long generation() {
      return generation;
    }

    private synchronized void clear() {
      generation++;
      lastPromotionCommandTimeByContainer.clear();
      lastStartCommandTimeByContainer.clear();
      lastReassignmentTimeByContainer.clear();
      missingProgressStartTimeByContainer.clear();
      targetUnhealthyTimerByContainer.clear();
    }

    private void clearMissingProgress(long containerID) {
      missingProgressStartTimeByContainer.remove(containerID);
    }

    private void clear(long containerID) {
      lastPromotionCommandTimeByContainer.remove(containerID);
      lastStartCommandTimeByContainer.remove(containerID);
      lastReassignmentTimeByContainer.remove(containerID);
      missingProgressStartTimeByContainer.remove(containerID);
      targetUnhealthyTimerByContainer.remove(containerID);
    }

    private synchronized long unresponsiveTimeoutStartTime(
        SCMDRReplicationAssignment assignment, SCMDRProgressState progress,
        long nowMillis, long expectedGeneration) {
      if (generation != expectedGeneration) {
        return -1L;
      }
      if (progress != null &&
          progress.getAssignmentEpoch() == assignment.getAssignmentEpoch() &&
          progress.getReportTime() > 0) {
        clearMissingProgress(assignment.getContainerID());
        return progress.getReportTime();
      }
      return missingProgressStartTimeByContainer.computeIfAbsent(
          assignment.getContainerID(), ignored -> nowMillis);
    }

    private void clearTargetUnhealthy(long containerID) {
      targetUnhealthyTimerByContainer.remove(containerID);
    }

    private synchronized long targetUnhealthyTimeoutStartTime(
        SCMDRReplicationAssignment assignment, TargetHealth targetHealth,
        long nowMillis, long expectedGeneration) {
      if (generation != expectedGeneration) {
        return -1L;
      }
      if (targetHealth != TargetHealth.UNHEALTHY) {
        // Reassignment requires continuously observed target unhealthiness.
        clearTargetUnhealthy(assignment.getContainerID());
        return 0L;
      }
      TargetUnhealthyTimer timer = targetUnhealthyTimerByContainer.compute(
          assignment.getContainerID(), (ignored, existing) ->
              existing != null && existing.matches(assignment) ? existing :
                  new TargetUnhealthyTimer(assignment, nowMillis));
      return timer.startTime;
    }

    private static final class TargetUnhealthyTimer {
      private final long assignmentEpoch;
      private final DatanodeID targetDatanode;
      private final long startTime;

      private TargetUnhealthyTimer(SCMDRReplicationAssignment assignment,
          long startTime) {
        this.assignmentEpoch = assignment.getAssignmentEpoch();
        this.targetDatanode = assignment.getTargetDn().getID();
        this.startTime = startTime;
      }

      private boolean matches(SCMDRReplicationAssignment assignment) {
        return assignmentEpoch == assignment.getAssignmentEpoch() &&
            targetDatanode.equals(assignment.getTargetDn().getID());
      }
    }

    private boolean isInReassignmentCooldown(long containerID, long nowMillis,
        long cooldownMillis) {
      Long lastReassignmentTime =
          lastReassignmentTimeByContainer.get(containerID);
      return lastReassignmentTime != null &&
          nowMillis - lastReassignmentTime < cooldownMillis;
    }

    private synchronized void recordReassignment(long containerID,
        long nowMillis, long expectedGeneration) {
      if (generation == expectedGeneration) {
        lastReassignmentTimeByContainer.put(containerID, nowMillis);
      }
    }

    private void clearPromotionCommandTime(long containerID) {
      lastPromotionCommandTimeByContainer.remove(containerID);
    }

    private void clearStartCommandTime(long containerID) {
      lastStartCommandTimeByContainer.remove(containerID);
    }

    private boolean shouldRetryStartCommand(long containerID, long nowMillis,
        long retryIntervalMillis) {
      Long lastCommandTime =
          lastStartCommandTimeByContainer.get(containerID);
      return lastCommandTime == null ||
          nowMillis - lastCommandTime >= retryIntervalMillis;
    }

    private synchronized void recordStartCommand(long containerID,
        long nowMillis, long expectedGeneration) {
      if (generation == expectedGeneration) {
        lastStartCommandTimeByContainer.put(containerID, nowMillis);
      }
    }

    private boolean shouldRetryPromotionCommand(long containerID,
        long nowMillis, long retryIntervalMillis) {
      Long lastCommandTime =
          lastPromotionCommandTimeByContainer.get(containerID);
      return lastCommandTime == null ||
          nowMillis - lastCommandTime >= retryIntervalMillis;
    }

    private synchronized void recordPromotionCommand(long containerID,
        long nowMillis, long expectedGeneration) {
      if (generation == expectedGeneration) {
        lastPromotionCommandTimeByContainer.put(containerID, nowMillis);
      }
    }
  }

  /**
   * Alert-only RPO state derived from SCM's latest accepted progress report.
   */
  public enum RPOState {
    OK,
    WARNING,
    CRITICAL,
    UNKNOWN
  }

  private static final class AssignmentAbandonResult {
    private static final AssignmentAbandonResult NOT_ELIGIBLE = new AssignmentAbandonResult(false, "");

    private final boolean shouldAbandon;
    private final String message;

    private AssignmentAbandonResult(boolean shouldAbandon, String message) {
      this.shouldAbandon = shouldAbandon;
      this.message = message;
    }

    private boolean shouldAbandon() {
      return shouldAbandon;
    }

    private String getMessage() {
      return message;
    }
  }

  private enum ReconciliationAction {
    NONE,
    CHECKPOINT_RECONCILED,
    REISSUED,
    PROMOTION_RETRIED,
    REASSIGNED,
    START_RETRIED,
    FALLBACK_RETRIED,
    PROMOTED_CLEANED_UP,
    ASSIGNMENT_ABANDONED,
    ASSIGNMENT_ABANDON_FAILED,
    SOURCE_CONTAINER_MISSING,
  }

  private enum TargetHealth {
    HEALTHY,
    UNHEALTHY,
    UNKNOWN
  }

  /**
   * Lifecycle filter for DR report rows.
   */
  public enum ReportFilter {
    ACTIVE,
    PROMOTED,
    STATES,
    ALL
  }

  /**
   * Classifies a volatile DR replica report against SCM's current assignment.
   *
   * <p>Stale reports identify target DNs that may retain a DR replica. SCM uses
   * them for diagnostics and to avoid selecting a potentially dirty target
   * when reassigning the same container.
   */
  public enum DRReplicaDiagnostic {
    /** The report is from the current, non-promoted assignment target. */
    ACTIVE_TARGET,
    /** A DN reports a DR replica but SCM has no assignment for the container. */
    STALE_NO_ASSIGNMENT,
    /** A DN other than the current target reports a DR replica for this assignment. */
    STALE_NON_TARGET,
    /** A DN reports a DR replica from an assignment epoch superseded by reassignment. */
    STALE_OLD_ASSIGNMENT,
    /**
     * The current target reports its former DR replica after promotion. The
     * normal container replica is valid, so this cached report is not an
     * operator action item and is excluded from stale-replica report output.
     */
    PROMOTED
  }

  /**
   * Volatile DR replica report captured for status and diagnostics.
   */
  public static final class DRReplicaReport {
    private final long containerID;
    private final DatanodeDetails datanode;
    private final long sourceBlockCommitSequenceId;
    private final long durableBlockCommitSequenceId;
    private final ContainerReplicaProto.State state;
    private final long assignmentEpoch;
    private final long observedTime;
    private final DRReplicaDiagnostic diagnostic;

    @SuppressWarnings("checkstyle:ParameterNumber")
    DRReplicaReport(long containerID, DatanodeDetails datanode,
        long sourceBlockCommitSequenceId, long durableBlockCommitSequenceId,
        ContainerReplicaProto.State state, long assignmentEpoch,
        long observedTime, DRReplicaDiagnostic diagnostic) {
      this.containerID = containerID;
      this.datanode = datanode;
      this.sourceBlockCommitSequenceId = sourceBlockCommitSequenceId;
      this.durableBlockCommitSequenceId = durableBlockCommitSequenceId;
      this.state = state;
      this.assignmentEpoch = assignmentEpoch;
      this.observedTime = observedTime;
      this.diagnostic = diagnostic;
    }

    public long getContainerID() {
      return containerID;
    }

    public DatanodeDetails getDatanode() {
      return datanode;
    }

    public long getSourceBlockCommitSequenceId() {
      return sourceBlockCommitSequenceId;
    }

    public long getDurableBlockCommitSequenceId() {
      return durableBlockCommitSequenceId;
    }

    public ContainerReplicaProto.State getState() {
      return state;
    }

    public long getAssignmentEpoch() {
      return assignmentEpoch;
    }

    public long getObservedTime() {
      return observedTime;
    }

    public DRReplicaDiagnostic getDiagnostic() {
      return diagnostic;
    }

    private DRReplicaReport withDiagnostic(DRReplicaDiagnostic newDiagnostic) {
      if (diagnostic == newDiagnostic) {
        return this;
      }
      return new DRReplicaReport(containerID, datanode,
          sourceBlockCommitSequenceId, durableBlockCommitSequenceId, state,
          assignmentEpoch, observedTime, newDiagnostic);
    }
  }
}
