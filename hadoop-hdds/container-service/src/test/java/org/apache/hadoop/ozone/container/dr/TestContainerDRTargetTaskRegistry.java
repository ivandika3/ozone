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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Ticker;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class TestContainerDRTargetTaskRegistry {

  @Test
  void rejectsInvalidStaleCommandRetention() {
    assertThatThrownBy(() -> new ContainerDRTargetTaskRegistry(
        null, Ticker.systemTicker()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("staleCommandRetention");
    assertThatThrownBy(() -> new ContainerDRTargetTaskRegistry(
        Duration.ZERO, Ticker.systemTicker()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("staleCommandRetention");
    assertThatThrownBy(() -> new ContainerDRTargetTaskRegistry(
        Duration.ofSeconds(-1), Ticker.systemTicker()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("staleCommandRetention");
    assertThatThrownBy(() -> new ContainerDRTargetTaskRegistry(
        Duration.ofSeconds(Long.MAX_VALUE), Ticker.systemTicker()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("staleCommandRetention");
  }

  @Test
  void rejectsNullTicker() {
    assertThatThrownBy(() -> new ContainerDRTargetTaskRegistry(
        Duration.ofHours(24), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ticker");
  }

  @Test
  void cancelAllDoesNotHoldRegistryMonitorWhileCancelling() throws Exception {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    BlockingCancelTask task = new BlockingCancelTask(1L, 7L);
    subject.register(task);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> cancellation = executor.submit(subject::cancelAll);
      assertThat(task.cancelStarted.await(5, TimeUnit.SECONDS)).isTrue();

      Future<ContainerDRTargetTaskRegistry.ActiveTask> registration =
          executor.submit(() -> subject.register(new RecordingTask(2L, 8L)));
      assertThat(registration.get(5, TimeUnit.SECONDS)).isNotNull();

      task.releaseCancel.countDown();
      cancellation.get(5, TimeUnit.SECONDS);
    } finally {
      task.releaseCancel.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void rejectsSecondActiveTaskForContainer() {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    RecordingTask original = new RecordingTask(1L, 7L);
    ContainerDRTargetTaskRegistry.ActiveTask activeTask =
        subject.register(original);

    assertThatIllegalStateException()
        .isThrownBy(() -> subject.register(new RecordingTask(1L, 8L)));
    assertThat(subject.get(1L)).isSameAs(activeTask);
  }

  @Test
  void promotionCapturesOnlyMatchingActiveTask() {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    subject.register(new RecordingTask(1L, 7L));

    ContainerDRTargetTaskRegistry.PromotionReservation reservation =
        subject.beginPromotion(1L, 7L);

    assertThat(reservation).isNotNull();
    assertThat(reservation.getActiveTask()).isNotNull();
    assertThat(reservation.getActiveTask().getAssignmentEpoch()).isEqualTo(7L);
    assertThat(subject.isPromotionInProgress(1L)).isTrue();
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isTrue();
    subject.endPromotion(reservation);
    assertThat(subject.isPromotionInProgress(1L)).isFalse();
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isTrue();
  }

  @Test
  void promotionDefersForDifferentActiveTaskEpoch() {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    subject.register(new RecordingTask(1L, 8L));

    assertThat(subject.beginPromotion(1L, 7L)).isNull();
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isFalse();
    assertThat(subject.isInvalidStartEpoch(1L, 8L)).isFalse();
  }

  @Test
  void cleanupInvalidatesPromotionEvenWhenPromotionIsInProgress() {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    ContainerDRTargetTaskRegistry.PromotionReservation promotion =
        subject.beginPromotion(1L, 7L);

    assertThat(promotion).isNotNull();
    assertThat(subject.beginCleanup(1L, 7L)).isNull();
    subject.endPromotion(promotion);
    assertThat(subject.beginPromotion(1L, 7L)).isNull();
    assertThat(subject.beginPromotion(1L, 8L)).isNotNull();
  }

  @Test
  void invalidEpochFencesExpireAfterRetentionWithoutReadExtension() {
    AtomicLong nowNanos = new AtomicLong();
    ContainerDRTargetTaskRegistry subject =
        new ContainerDRTargetTaskRegistry(Duration.ofHours(24),
            new Ticker() {
              @Override
              public long read() {
                return nowNanos.get();
              }
            });
    ContainerDRTargetTaskRegistry.CleanupReservation completedCleanup =
        subject.beginCleanup(1L, 7L);
    subject.endCleanup(completedCleanup, true);
    ContainerDRTargetTaskRegistry.CleanupReservation cleanup =
        subject.beginCleanup(2L, 7L);
    subject.endCleanup(cleanup, false);

    nowNanos.set(Duration.ofHours(23).toNanos());
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isTrue();
    assertThat(subject.beginPromotion(2L, 7L)).isNull();

    nowNanos.set(Duration.ofHours(24).toNanos());
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isFalse();
    assertThat(subject.beginPromotion(2L, 7L)).isNotNull();
  }

  @Test
  void inFlightPromotionRemainsInvalidAfterRetention() {
    AtomicLong nowNanos = new AtomicLong();
    ContainerDRTargetTaskRegistry subject =
        new ContainerDRTargetTaskRegistry(Duration.ofHours(24),
            new Ticker() {
              @Override
              public long read() {
                return nowNanos.get();
              }
            });
    ContainerDRTargetTaskRegistry.PromotionReservation promotion =
        subject.beginPromotion(1L, 7L);

    assertThat(promotion).isNotNull();
    assertThat(subject.isPromotionValid(promotion)).isTrue();
    assertThat(subject.beginCleanup(1L, 7L)).isNull();
    assertThat(subject.isPromotionValid(promotion)).isFalse();

    nowNanos.set(Duration.ofHours(24).toNanos());

    assertThat(subject.isPromotionValid(promotion)).isFalse();
    subject.endPromotion(promotion);
    assertThat(subject.beginPromotion(1L, 7L)).isNotNull();
  }

  @Test
  void targetOperationsAreMutuallyExclusive() {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    ContainerDRTargetTaskRegistry.StartReservation start =
        subject.beginStart(1L, 7L);

    assertThat(start).isNotNull();
    assertThat(subject.beginStart(1L, 7L)).isNull();
    assertThat(subject.beginCleanup(1L, 7L)).isNull();
    assertThat(subject.beginPromotion(1L, 7L)).isNull();
    subject.endStart(start);

    ContainerDRTargetTaskRegistry.ValidationReservation validation =
        subject.beginValidation(1L, 7L);
    assertThat(validation).isNotNull();
    assertThat(subject.beginCleanup(1L, 7L)).isNull();
    assertThat(subject.beginPromotion(1L, 7L)).isNull();
    subject.endValidation(validation);

    ContainerDRTargetTaskRegistry.CleanupReservation cleanup =
        subject.beginCleanup(1L, 7L);

    assertThat(cleanup).isNotNull();
    assertThat(subject.beginPromotion(1L, 7L)).isNull();
    subject.endCleanup(cleanup, false);

    assertThat(subject.beginPromotion(1L, 7L)).isNull();
    ContainerDRTargetTaskRegistry.PromotionReservation promotion =
        subject.beginPromotion(1L, 8L);
    assertThat(promotion).isNotNull();
    assertThat(subject.beginCleanup(1L, 7L)).isNull();
    subject.endPromotion(promotion);
  }

  @Test
  void onlySuccessfulCleanupInvalidatesStartEpoch() {
    ContainerDRTargetTaskRegistry subject = new ContainerDRTargetTaskRegistry();
    ContainerDRTargetTaskRegistry.CleanupReservation failed =
        subject.beginCleanup(1L, 7L);
    subject.endCleanup(failed, false);
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isFalse();

    ContainerDRTargetTaskRegistry.CleanupReservation completed =
        subject.beginCleanup(1L, 7L);
    subject.endCleanup(completed, true);
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isTrue();
  }

  @Test
  void invalidStartEpochExpiresAfterRetentionWithoutReadExtension() {
    AtomicLong nowNanos = new AtomicLong();
    ContainerDRTargetTaskRegistry subject =
        new ContainerDRTargetTaskRegistry(Duration.ofHours(24),
            new Ticker() {
              @Override
              public long read() {
                return nowNanos.get();
              }
            });
    ContainerDRTargetTaskRegistry.CleanupReservation reservation =
        subject.beginCleanup(1L, 7L);
    subject.endCleanup(reservation, true);

    nowNanos.set(Duration.ofHours(23).toNanos());
    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isTrue();
    nowNanos.set(Duration.ofHours(24).toNanos());

    assertThat(subject.isInvalidStartEpoch(1L, 7L)).isFalse();
  }

  private static final class RecordingTask implements ContainerDRTask {
    private final long containerID;
    private final long assignmentEpoch;
    private boolean cancelled;

    private RecordingTask(long containerID, long assignmentEpoch) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
    }

    @Override
    public long getContainerID() {
      return containerID;
    }

    @Override
    public long getAssignmentEpoch() {
      return assignmentEpoch;
    }

    @Override
    public void cancel() {
      cancelled = true;
    }

    @Override
    public void run() {
    }
  }

  private static final class BlockingCancelTask implements ContainerDRTask {
    private final long containerID;
    private final long assignmentEpoch;
    private final CountDownLatch cancelStarted = new CountDownLatch(1);
    private final CountDownLatch releaseCancel = new CountDownLatch(1);

    private BlockingCancelTask(long containerID, long assignmentEpoch) {
      this.containerID = containerID;
      this.assignmentEpoch = assignmentEpoch;
    }

    @Override
    public long getContainerID() {
      return containerID;
    }

    @Override
    public long getAssignmentEpoch() {
      return assignmentEpoch;
    }

    @Override
    public void cancel() {
      cancelStarted.countDown();
      try {
        releaseCancel.await(30, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    @Override
    public void run() {
    }
  }
}
