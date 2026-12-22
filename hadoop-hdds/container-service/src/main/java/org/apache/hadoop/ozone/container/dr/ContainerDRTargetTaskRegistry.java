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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Tracks active target-side DR tasks so stale replica cleanup can stop the
 * matching assignment before deleting its container.
 *
 * <p>This class is thread-safe. The intrinsic lock guards active tasks, invalid
 * start epochs, and per-container target-operation reservations. The start
 * command handler reserves its container before creating and registering the
 * task. Potentially blocking task creation, cancellation, task waits, and
 * container work run outside the intrinsic lock so one container does not
 * block registry access for other containers.
 */
public final class ContainerDRTargetTaskRegistry {
  static final class ActiveTask {
    private final ContainerDRTask task;
    private final CountDownLatch finished = new CountDownLatch(1);

    private ActiveTask(ContainerDRTask task) {
      this.task = task;
    }

    ContainerDRTask getTask() {
      return task;
    }

    long getAssignmentEpoch() {
      return task.getAssignmentEpoch();
    }

    void cancel() {
      task.cancel();
    }

    void finished() {
      finished.countDown();
    }

    boolean await(Duration timeout) throws InterruptedException {
      return finished.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    boolean isFinished() {
      return finished.getCount() == 0;
    }
  }

  static final class StartReservation {
    private final long containerID;
    private final long assignmentEpoch;

    private StartReservation(long containerID, long assignmentEpoch) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
    }
  }

  static final class CleanupReservation {
    private final long containerID;
    private final long assignmentEpoch;
    private final ActiveTask activeTask;

    private CleanupReservation(long containerID, long assignmentEpoch,
        ActiveTask activeTask) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
      this.activeTask = activeTask;
    }

    ActiveTask getActiveTask() {
      return activeTask;
    }
  }

  static final class PromotionReservation {
    private final long containerID;
    private final long assignmentEpoch;
    private final ActiveTask activeTask;
    private boolean invalidated;

    private PromotionReservation(long containerID, long assignmentEpoch,
        ActiveTask activeTask) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
      this.activeTask = activeTask;
    }

    ActiveTask getActiveTask() {
      return activeTask;
    }
  }

  static final class ValidationReservation {
    private final long containerID;
    private final long assignmentEpoch;
    private final ActiveTask activeTask;

    private ValidationReservation(long containerID, long assignmentEpoch,
        ActiveTask activeTask) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
      this.activeTask = activeTask;
    }

    ActiveTask getActiveTask() {
      return activeTask;
    }
  }

  // Guarded by this.
  private final Map<Long, ActiveTask> activeTasks = new HashMap<>();
  // Guarded by this.
  private final Map<Long, StartReservation> startsInProgress = new HashMap<>();
  /**
   * Highest invalidated start epoch per container. Entries expire after the
   * configured stale-command retention period.
   */
  private final Cache<Long, Long> maxInvalidStartEpochs;
  /**
   * Highest invalidated promotion epoch per container. Entries expire after
   * the configured stale-command retention period.
   */
  private final Cache<Long, Long> maxInvalidPromotionEpochs;
  // Guarded by this.
  private final Map<Long, CleanupReservation> cleanupsInProgress =
      new HashMap<>();
  // Guarded by this.
  // Guarded by this.
  private final Map<Long, PromotionReservation> promotionsInProgress =
      new HashMap<>();
  // Guarded by this.
  private final Map<Long, ValidationReservation> validationsInProgress =
      new HashMap<>();

  public ContainerDRTargetTaskRegistry() {
    this(Duration.ofHours(24), Ticker.systemTicker());
  }

  public ContainerDRTargetTaskRegistry(Duration staleCommandRetention,
      Ticker ticker) {
    if (staleCommandRetention == null || staleCommandRetention.isZero() ||
        staleCommandRetention.isNegative()) {
      throw new IllegalArgumentException(
          "staleCommandRetention must be greater than zero");
    }
    if (ticker == null) {
      throw new IllegalArgumentException("ticker must not be null");
    }
    final long staleCommandRetentionNanos;
    try {
      staleCommandRetentionNanos = staleCommandRetention.toNanos();
    } catch (ArithmeticException ex) {
      throw new IllegalArgumentException(
          "staleCommandRetention must be representable in nanoseconds", ex);
    }
    maxInvalidStartEpochs = Caffeine.newBuilder()
        .expireAfterWrite(staleCommandRetentionNanos, TimeUnit.NANOSECONDS)
        .ticker(ticker)
        .build();
    maxInvalidPromotionEpochs = Caffeine.newBuilder()
        .expireAfterWrite(staleCommandRetentionNanos, TimeUnit.NANOSECONDS)
        .ticker(ticker)
        .build();
  }

  synchronized ActiveTask get(long containerID) {
    return activeTasks.get(containerID);
  }

  synchronized ActiveTask register(ContainerDRTask task) {
    long containerID = task.getContainerID();
    if (activeTasks.containsKey(containerID)) {
      throw new IllegalStateException(
          "Container " + containerID + " already has an active DR task");
    }
    ActiveTask activeTask = new ActiveTask(task);
    activeTasks.put(containerID, activeTask);
    return activeTask;
  }

  synchronized StartReservation beginStart(long containerID,
      long assignmentEpoch) {
    if (isInvalidStartEpoch(containerID, assignmentEpoch) ||
        activeTasks.containsKey(containerID) ||
        hasTargetOperationInProgress(containerID)) {
      return null;
    }
    StartReservation reservation =
        new StartReservation(containerID, assignmentEpoch);
    startsInProgress.put(containerID, reservation);
    return reservation;
  }

  synchronized ActiveTask register(StartReservation reservation,
      ContainerDRTask task) {
    if (task.getContainerID() != reservation.containerID ||
        task.getAssignmentEpoch() != reservation.assignmentEpoch) {
      throw new IllegalArgumentException(
          "DR task does not match its start reservation");
    }
    if (!startsInProgress.remove(reservation.containerID, reservation)) {
      throw new IllegalStateException(
          "DR start reservation is no longer active");
    }
    return register(task);
  }

  synchronized void endStart(StartReservation reservation) {
    startsInProgress.remove(reservation.containerID, reservation);
  }

  synchronized void remove(ActiveTask activeTask) {
    long containerID = activeTask.getTask().getContainerID();
    activeTasks.remove(containerID, activeTask);
  }

  synchronized int size() {
    return activeTasks.size();
  }

  void cancelAll() {
    List<ActiveTask> tasks;
    synchronized (this) {
      tasks = new ArrayList<>(activeTasks.values());
    }
    tasks.forEach(ActiveTask::cancel);
  }

  synchronized boolean isCleanupInProgress(long containerID) {
    return cleanupsInProgress.containsKey(containerID);
  }

  synchronized CleanupReservation beginCleanup(long containerID,
      long assignmentEpoch) {
    recordMaxInvalidPromotionEpoch(containerID, assignmentEpoch);
    if (hasTargetOperationInProgress(containerID)) {
      return null;
    }
    ActiveTask activeTask = activeTasks.get(containerID);
    CleanupReservation reservation = new CleanupReservation(containerID,
        assignmentEpoch,
        activeTask != null && !activeTask.isFinished() ? activeTask : null);
    cleanupsInProgress.put(containerID, reservation);
    return reservation;
  }

  synchronized void endCleanup(CleanupReservation reservation,
      boolean completed) {
    if (cleanupsInProgress.remove(reservation.containerID, reservation) &&
        completed) {
      recordMaxInvalidStartEpoch(reservation.containerID,
          reservation.assignmentEpoch);
    }
  }

  synchronized PromotionReservation beginPromotion(long containerID,
      long assignmentEpoch) {
    if (isInvalidPromotionEpoch(containerID, assignmentEpoch) ||
        hasTargetOperationInProgress(containerID)) {
      return null;
    }
    ActiveTask activeTask = activeTasks.get(containerID);
    if (activeTask != null && !activeTask.isFinished() &&
        activeTask.getAssignmentEpoch() != assignmentEpoch) {
      return null;
    }
    recordMaxInvalidStartEpoch(containerID, assignmentEpoch);
    PromotionReservation reservation = new PromotionReservation(containerID,
        assignmentEpoch,
        activeTask != null && !activeTask.isFinished() ? activeTask : null);
    promotionsInProgress.put(containerID, reservation);
    return reservation;
  }

  synchronized boolean isPromotionValid(PromotionReservation reservation) {
    return promotionsInProgress.get(reservation.containerID) == reservation &&
        !reservation.invalidated &&
        !isInvalidPromotionEpoch(reservation.containerID,
            reservation.assignmentEpoch);
  }

  synchronized void endPromotion(PromotionReservation reservation) {
    promotionsInProgress.remove(reservation.containerID, reservation);
  }

  synchronized boolean isPromotionInProgress(long containerID) {
    return promotionsInProgress.containsKey(containerID);
  }

  synchronized ValidationReservation beginValidation(long containerID,
      long assignmentEpoch) {
    if (hasTargetOperationInProgress(containerID)) {
      return null;
    }
    ActiveTask activeTask = activeTasks.get(containerID);
    if (activeTask != null && !activeTask.isFinished() &&
        activeTask.getAssignmentEpoch() != assignmentEpoch) {
      return null;
    }
    ValidationReservation reservation = new ValidationReservation(containerID,
        assignmentEpoch,
        activeTask != null && !activeTask.isFinished() ? activeTask : null);
    validationsInProgress.put(containerID, reservation);
    return reservation;
  }

  synchronized void endValidation(ValidationReservation reservation) {
    validationsInProgress.remove(reservation.containerID, reservation);
  }

  private boolean hasTargetOperationInProgress(long containerID) {
    return startsInProgress.containsKey(containerID) ||
        cleanupsInProgress.containsKey(containerID) ||
        validationsInProgress.containsKey(containerID) ||
        promotionsInProgress.containsKey(containerID);
  }

  private synchronized void recordMaxInvalidStartEpoch(long containerID,
      long assignmentEpoch) {
    maxInvalidStartEpochs.asMap().merge(containerID, assignmentEpoch,
        Math::max);
  }

  private synchronized void recordMaxInvalidPromotionEpoch(long containerID,
      long assignmentEpoch) {
    PromotionReservation reservation = promotionsInProgress.get(containerID);
    if (reservation != null &&
        reservation.assignmentEpoch <= assignmentEpoch) {
      reservation.invalidated = true;
    }
    maxInvalidPromotionEpochs.asMap().merge(containerID, assignmentEpoch,
        Math::max);
  }

  private synchronized boolean isInvalidPromotionEpoch(long containerID,
      long assignmentEpoch) {
    Long maxInvalidEpoch =
        maxInvalidPromotionEpochs.getIfPresent(containerID);
    return maxInvalidEpoch != null && assignmentEpoch <= maxInvalidEpoch;
  }

  synchronized boolean isInvalidStartEpoch(long containerID,
      long assignmentEpoch) {
    Long maxInvalidEpoch = maxInvalidStartEpochs.getIfPresent(containerID);
    return maxInvalidEpoch != null && assignmentEpoch <= maxInvalidEpoch;
  }
}
