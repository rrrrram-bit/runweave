package com.runweave.worker.handler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExecutionControlTest {

    @Test
    void unboundedReturnsIndependentInstancesAndContextPreservesIndependence() {
        ExecutionControl c1 = ExecutionControl.unbounded();
        ExecutionControl c2 = ExecutionControl.unbounded();
        assertThat(c1).isNotSameAs(c2);
        assertThat(c1.deadlineNanos()).isEmpty();
        assertThat(c1.remainingNanos()).isEmpty();

        c1.cancel();
        assertThat(c1.isCancelled()).isTrue();
        assertThat(c2.isCancelled()).isFalse();

        JobExecutionContext ctx1 = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("k", "v"));
        JobExecutionContext ctx2 = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("k", "v"));
        ctx1.executionControl().cancel();
        assertThat(ctx1.executionControl().isCancelled()).isTrue();
        assertThat(ctx2.executionControl().isCancelled()).isFalse();

        ExecutionControl custom = ExecutionControl.withTimeout(Duration.ofSeconds(10));
        JobExecutionContext ctx3 = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("k", "v"), custom);
        assertThat(ctx3.executionControl()).isSameAs(custom);
        assertThatThrownBy(() -> ctx3.payload().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void listenerRunsExactlyOnceSupportsDeregistrationPostCancelAndExceptionIsolation() throws Exception {
        ExecutionControl control = ExecutionControl.unbounded();
        AtomicInteger firstCalls = new AtomicInteger();
        AtomicInteger secondCalls = new AtomicInteger();
        AtomicInteger removedCalls = new AtomicInteger();

        control.onCancel(() -> {
            firstCalls.incrementAndGet();
            throw new RuntimeException("boom");
        });
        AutoCloseable removable = control.onCancel(removedCalls::incrementAndGet);
        control.onCancel(secondCalls::incrementAndGet);

        removable.close();

        control.cancel();
        control.cancel(); // idempotent

        assertThat(firstCalls.get()).isEqualTo(1);
        assertThat(secondCalls.get()).isEqualTo(1);
        assertThat(removedCalls.get()).isZero();

        AtomicInteger postCancelCalls = new AtomicInteger();
        control.onCancel(postCancelCalls::incrementAndGet);
        assertThat(postCancelCalls.get()).isEqualTo(1);
    }

    @Test
    void expiredDeadlineTriggersCancellationAndListeners() {
        ExecutionControl expired = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000_000L);
        AtomicInteger calls = new AtomicInteger();
        expired.onCancel(calls::incrementAndGet);

        assertThat(expired.remainingNanos()).hasValue(0L);
        assertThat(expired.isCancelled()).isTrue();
        assertThat(expired.isExpired()).isTrue();
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void activeDeadlineIsExpiredAndRemainingNanosAndTimeoutValidation() {
        ExecutionControl unbounded = ExecutionControl.unbounded();
        assertThat(unbounded.isExpired()).isFalse();
        assertThat(unbounded.remainingNanos()).isEmpty();

        ExecutionControl active = ExecutionControl.withTimeout(Duration.ofSeconds(30));
        assertThat(active.deadlineNanos()).isPresent();
        assertThat(active.isExpired()).isFalse();
        assertThat(active.isCancelled()).isFalse();
        assertThat(active.remainingNanos()).isPresent();
        assertThat(active.remainingNanos().getAsLong()).isPositive();

        assertThatThrownBy(() -> ExecutionControl.withTimeout(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ExecutionControl.withTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExecutionControl.withTimeout(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class);

        ExecutionControl huge = ExecutionControl.withTimeout(Duration.ofDays(400_000));
        assertThat(huge.isExpired()).isFalse();
        assertThat(huge.isCancelled()).isFalse();
        assertThat(huge.remainingNanos()).isPresent();
        assertThat(huge.remainingNanos().getAsLong()).isPositive();

        ExecutionControl expiredByCheck = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1L);
        assertThat(expiredByCheck.isExpired()).isTrue();
        assertThat(expiredByCheck.isCancelled()).isTrue();
    }

    @Test
    void reentrantCancellationAndOnCancelDoNotDeadlockOrDuplicate() {
        ExecutionControl control = ExecutionControl.unbounded();
        AtomicInteger primaryCalls = new AtomicInteger();
        AtomicInteger nestedCalls = new AtomicInteger();

        control.onCancel(() -> {
            primaryCalls.incrementAndGet();
            control.cancel();
            control.onCancel(nestedCalls::incrementAndGet);
        });

        control.cancel();
        assertThat(primaryCalls.get()).isEqualTo(1);
        assertThat(nestedCalls.get()).isEqualTo(1);
    }

    @Test
    void concurrentDeregistrationAndCancellationNeverThrowsOrDoubleInvokes() throws Exception {
        for (int round = 0; round < 20; round++) {
            ExecutionControl control = ExecutionControl.unbounded();
            AtomicInteger calls = new AtomicInteger();
            AutoCloseable handle = control.onCancel(calls::incrementAndGet);

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                Future<?> closer = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    handle.close();
                    return null;
                });
                Future<?> canceller = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    control.cancel();
                    return null;
                });
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                closer.get(2, TimeUnit.SECONDS);
                canceller.get(2, TimeUnit.SECONDS);
            }
            assertThat(control.isCancelled()).isTrue();
            assertThat(calls.get()).isBetween(0, 1);
        }
    }

    @Test
    void concurrentRegistrationAndCancellationExecutesListenersSafely() throws Exception {
        for (int round = 0; round < 20; round++) {
            ExecutionControl control = ExecutionControl.unbounded();
            int threads = 8;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            AtomicInteger listenerCount = new AtomicInteger();

            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    final int idx = i;
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        start.await();
                        if (idx % 2 == 0) {
                            control.onCancel(listenerCount::incrementAndGet);
                        } else {
                            control.cancel();
                        }
                        return null;
                    }));
                }
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                for (Future<?> f : futures) {
                    f.get(2, TimeUnit.SECONDS);
                }
            }
            assertThat(control.isCancelled()).isTrue();
            assertThat(listenerCount.get()).isEqualTo(threads / 2);
        }
    }

    @Test
    void tracksAtomicReasonSourceSnapshotAndFirstCancellationWins() {
        ExecutionControl control = ExecutionControl.unbounded();
        assertThat(control.isCancelled()).isFalse();
        assertThat(control.cancellationReason()).isEmpty();
        assertThat(control.cancellationSnapshot()).isEmpty();
        assertThat(control.deadlineExceeded()).isFalse();

        control.cancel();
        assertThat(control.isCancelled()).isTrue();
        assertThat(control.cancellationReason()).contains(CancellationReason.EXPLICIT_CANCELLATION);
        assertThat(control.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.EXPLICIT_CANCELLATION, CancellationSource.LOCAL));

        // Subsequent local or parent cancellations cannot overwrite first reason/source
        control.cancel(CancellationReason.LEASE_LOST);
        control.cancelFromParent(CancellationReason.WORKER_SHUTDOWN);
        assertThat(control.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.EXPLICIT_CANCELLATION, CancellationSource.LOCAL));

        // Parent cancellation records PARENT source
        ExecutionControl parentCancelled = ExecutionControl.unbounded();
        parentCancelled.cancelFromParent(CancellationReason.WORKER_SHUTDOWN);
        assertThat(parentCancelled.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.WORKER_SHUTDOWN, CancellationSource.PARENT));
    }

    @Test
    void concurrentCancellationsRecordSingleConsistentWinningReasonAndSource() throws Exception {
        for (int round = 0; round < 30; round++) {
            ExecutionControl control = ExecutionControl.unbounded();
            int threads = 8;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();

            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    final int idx = i;
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        start.await();
                        if (idx % 2 == 0) {
                            control.cancel(CancellationReason.LEASE_LOST);
                        } else {
                            control.cancelFromParent(CancellationReason.WORKER_SHUTDOWN);
                        }
                        CancellationInfo snap = control.cancellationSnapshot().orElseThrow();
                        if (snap.reason() != control.cancellationReason().orElseThrow()) {
                            failure.compareAndSet(null, new AssertionError("Snapshot mismatch"));
                        }
                        return null;
                    }));
                }
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                for (Future<?> f : futures) {
                    f.get(2, TimeUnit.SECONDS);
                }
            }
            assertThat(failure.get()).isNull();
            CancellationInfo winner = control.cancellationSnapshot().orElseThrow();
            if (winner.source() == CancellationSource.LOCAL) {
                assertThat(winner.reason()).isEqualTo(CancellationReason.LEASE_LOST);
            } else {
                assertThat(winner.reason()).isEqualTo(CancellationReason.WORKER_SHUTDOWN);
            }
        }
    }

    @Test
    void repeatedDeregistrationIsSafeAndListenersExecuteOutsideInternalLock() throws Exception {
        ExecutionControl control = ExecutionControl.unbounded();
        AtomicInteger removedCalls = new AtomicInteger();
        AutoCloseable removable = control.onCancel(removedCalls::incrementAndGet);
        removable.close();
        removable.close(); // repeated close must be safe

        CountDownLatch insideListener = new CountDownLatch(1);
        CountDownLatch externalOpDone = new CountDownLatch(1);
        AtomicBoolean externalDeregisterSucceeded = new AtomicBoolean(false);

        AutoCloseable otherHandle = control.onCancel(() -> {});
        control.onCancel(() -> {
            insideListener.countDown();
            try {
                assertThat(externalOpDone.await(2, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> cancelFuture = pool.submit((Runnable) control::cancel);
            assertThat(insideListener.await(2, TimeUnit.SECONDS)).isTrue();

            // Must not deadlock acquiring internal lock while listener is running
            otherHandle.close();
            control.onCancel(() -> {});
            externalDeregisterSucceeded.set(true);
            externalOpDone.countDown();

            cancelFuture.get(2, TimeUnit.SECONDS);
        }

        assertThat(externalDeregisterSucceeded.get()).isTrue();
        assertThat(removedCalls.get()).isZero();
    }

    @Test
    void deadlineExpiryRecordsLocalDeadlineExceededOnceAndCannotOverwriteExplicitCancellation() {
        ExecutionControl expired = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000L);
        AtomicInteger listenerCalls = new AtomicInteger();
        expired.onCancel(listenerCalls::incrementAndGet);

        assertThat(expired.deadlineExceeded()).isTrue();
        assertThat(expired.isCancelled()).isTrue();
        assertThat(expired.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL));
        assertThat(listenerCalls.get()).isEqualTo(1);

        // Subsequent observations do not re-invoke listeners
        assertThat(expired.isExpired()).isTrue();
        assertThat(expired.remainingNanos()).hasValue(0L);
        assertThat(listenerCalls.get()).isEqualTo(1);

        // Explicit cancellation before expiry cannot be overwritten by deadlineExceeded()
        ExecutionControl explicitFirst = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000L);
        explicitFirst.cancel(CancellationReason.EXPLICIT_CANCELLATION);
        assertThat(explicitFirst.deadlineExceeded()).isFalse();
        assertThat(explicitFirst.isExpired()).isTrue();
        assertThat(explicitFirst.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.EXPLICIT_CANCELLATION, CancellationSource.LOCAL));
    }

    @Test
    void deregisteringOneOfTwoEqualRunnablesRemovesOnlyItsOwnRegistration() throws Exception {
        class EqualRunnable implements Runnable {
            private final AtomicInteger counter;

            EqualRunnable(AtomicInteger counter) {
                this.counter = counter;
            }

            @Override
            public void run() {
                counter.incrementAndGet();
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof EqualRunnable;
            }

            @Override
            public int hashCode() {
                return 42;
            }
        }

        AtomicInteger firstCalls = new AtomicInteger();
        AtomicInteger secondCalls = new AtomicInteger();
        EqualRunnable first = new EqualRunnable(firstCalls);
        EqualRunnable second = new EqualRunnable(secondCalls);
        assertThat(first).isEqualTo(second);

        ExecutionControl control = ExecutionControl.unbounded();
        AutoCloseable firstHandle = control.onCancel(first);
        AutoCloseable secondHandle = control.onCancel(second);

        firstHandle.close();
        firstHandle.close(); // repeated close is safe
        control.cancel();
        secondHandle.close(); // close after cancellation is safe

        assertThat(firstCalls.get()).isZero();
        assertThat(secondCalls.get()).isEqualTo(1);
    }

    @Test
    void parentReasonsPropagateToChildAndChildCancellationNeverCancelsParent() {
        for (CancellationReason reason : List.of(
                CancellationReason.EXPLICIT_CANCELLATION,
                CancellationReason.WORKER_SHUTDOWN,
                CancellationReason.LEASE_LOST)) {
            ExecutionControl parent = ExecutionControl.unbounded();
            try (ExecutionControl child = ExecutionControl.childUnbounded(parent)) {
                AtomicInteger childCalls = new AtomicInteger();
                child.onCancel(childCalls::incrementAndGet);

                parent.cancel(reason);

                assertThat(child.isCancelled()).isTrue();
                assertThat(child.cancellationSnapshot())
                        .contains(new CancellationInfo(reason, CancellationSource.PARENT));
                assertThat(childCalls.get()).isEqualTo(1);
            }
        }

        // Child-local cancellation must not cancel parent
        ExecutionControl activeParent = ExecutionControl.unbounded();
        try (ExecutionControl child = ExecutionControl.childUnbounded(activeParent)) {
            child.cancel(CancellationReason.EXPLICIT_CANCELLATION);
            assertThat(child.cancellationSnapshot())
                    .contains(new CancellationInfo(CancellationReason.EXPLICIT_CANCELLATION, CancellationSource.LOCAL));
            assertThat(activeParent.isCancelled()).isFalse();
        }
    }

    @Test
    void earlierParentOrEqualDeadlineIsParentOwnedAndPropagatesParentDeadlineExceeded() {
        long now = System.nanoTime();
        long earlierParentDeadline = now - 5_000L;
        long laterChildDeadline = now + 60_000_000_000L;

        // 1. Earlier parent deadline wins (and already-expired parent propagates immediately)
        ExecutionControl expiredParent = ExecutionControl.withDeadlineNanos(earlierParentDeadline);
        try (ExecutionControl child = ExecutionControl.childWithDeadlineNanos(expiredParent, laterChildDeadline)) {
            assertThat(child.isParentDeadlineOwned()).isTrue();
            assertThat(child.deadlineNanos()).hasValue(earlierParentDeadline);
            assertThat(child.isCancelled()).isTrue();
            assertThat(child.cancellationSnapshot())
                    .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.PARENT));
        }

        // 2. Equal deadlines are parent-owned
        long sharedDeadline = now - 1_000L;
        ExecutionControl equalParent = ExecutionControl.withDeadlineNanos(sharedDeadline);
        ExecutionControl equalChild = ExecutionControl.childWithDeadlineNanos(equalParent, sharedDeadline);
        assertThat(equalChild.isParentDeadlineOwned()).isTrue();
        assertThat(equalChild.deadlineExceeded()).isTrue();
        assertThat(equalChild.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.PARENT));
        assertThat(equalParent.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL));
        equalChild.close();
    }

    @Test
    void earlierChildDeadlineIsLocalOwnedAndDoesNotCancelParent() {
        long now = System.nanoTime();
        long laterParentDeadline = now + 60_000_000_000L;
        long earlierChildDeadline = now - 1_000L;

        ExecutionControl parent = ExecutionControl.withDeadlineNanos(laterParentDeadline);
        try (ExecutionControl child = ExecutionControl.childWithDeadlineNanos(parent, earlierChildDeadline)) {
            assertThat(child.isParentDeadlineOwned()).isFalse();
            assertThat(child.deadlineNanos()).hasValue(earlierChildDeadline);
            assertThat(child.deadlineExceeded()).isTrue();
            assertThat(child.cancellationSnapshot())
                    .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL));
            assertThat(parent.isCancelled()).isFalse();

            // Parent cancellation afterward still does not overwrite child's LOCAL deadline snapshot
            parent.cancel(CancellationReason.WORKER_SHUTDOWN);
            assertThat(child.cancellationSnapshot())
                    .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL));
        }
    }

    @Test
    void parentCancellationRacingWithChildLocalDeadlineRemainsDeterministic() throws Exception {
        for (int round = 0; round < 30; round++) {
            long pastChildDeadline = System.nanoTime() - 1_000L;
            ExecutionControl parent = ExecutionControl.unbounded();
            try (ExecutionControl child = ExecutionControl.childWithDeadlineNanos(parent, pastChildDeadline)) {
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                    Future<?> parentTask = pool.submit(() -> {
                        ready.countDown();
                        start.await();
                        parent.cancel(CancellationReason.LEASE_LOST);
                        return null;
                    });
                    Future<?> childTask = pool.submit(() -> {
                        ready.countDown();
                        start.await();
                        child.isExpired();
                        return null;
                    });
                    assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                    start.countDown();
                    parentTask.get(2, TimeUnit.SECONDS);
                    childTask.get(2, TimeUnit.SECONDS);
                }

                CancellationInfo snap = child.cancellationSnapshot().orElseThrow();
                if (snap.source() == CancellationSource.PARENT) {
                    assertThat(snap.reason()).isEqualTo(CancellationReason.LEASE_LOST);
                } else {
                    assertThat(snap.reason()).isEqualTo(CancellationReason.DEADLINE_EXCEEDED);
                    assertThat(snap.source()).isEqualTo(CancellationSource.LOCAL);
                }
            }
        }
    }

    @Test
    void closingCompletedChildDeregistersParentListener() {
        ExecutionControl parent = ExecutionControl.unbounded();
        ExecutionControl child = ExecutionControl.childWithTimeout(parent, Duration.ofSeconds(30));
        AtomicInteger childListenerCalls = new AtomicInteger();
        child.onCancel(childListenerCalls::incrementAndGet);

        child.close();
        child.close(); // idempotent

        parent.cancel(CancellationReason.EXPLICIT_CANCELLATION);
        assertThat(child.isCancelled()).isFalse();
        assertThat(childListenerCalls.get()).isZero();
    }

    @Test
    void localAndParentCancellationWithZeroChildListenersCleansUpParentRegistration() {
        ExecutionControl parent1 = ExecutionControl.unbounded();
        ExecutionControl child1 = ExecutionControl.childUnbounded(parent1);
        assertThat(child1.hasParentRegistration()).isTrue();
        assertThat(parent1.listenerCount()).isEqualTo(1);

        child1.cancel(CancellationReason.EXPLICIT_CANCELLATION);
        assertThat(child1.hasParentRegistration()).isFalse();
        assertThat(parent1.listenerCount()).isZero();

        ExecutionControl parent2 = ExecutionControl.unbounded();
        ExecutionControl child2 = ExecutionControl.childUnbounded(parent2);
        assertThat(child2.hasParentRegistration()).isTrue();
        assertThat(parent2.listenerCount()).isEqualTo(1);

        parent2.cancel(CancellationReason.WORKER_SHUTDOWN);
        assertThat(child2.isCancelled()).isTrue();
        assertThat(child2.hasParentRegistration()).isFalse();
        assertThat(parent2.listenerCount()).isZero();
    }

    @Test
    void parentListenerCleanupOccursBeforeBlockingChildCallbackFinishes() throws Exception {
        ExecutionControl parent = ExecutionControl.unbounded();
        ExecutionControl child = ExecutionControl.childUnbounded(parent);

        CountDownLatch callbackStarted = new CountDownLatch(1);
        CountDownLatch allowCallbackFinish = new CountDownLatch(1);

        child.onCancel(() -> {
            callbackStarted.countDown();
            try {
                assertThat(allowCallbackFinish.await(2, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> cancelFuture = pool.submit(() -> child.cancel(CancellationReason.EXPLICIT_CANCELLATION));
            assertThat(callbackStarted.await(2, TimeUnit.SECONDS)).isTrue();

            assertThat(child.hasParentRegistration()).isFalse();
            assertThat(parent.listenerCount()).isZero();

            allowCallbackFinish.countDown();
            cancelFuture.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void parentDeadlineExpiringAfterChildCreationPropagatesDeadlineExceededWithParentSource() {
        ExecutionControl parent = ExecutionControl.withTimeout(Duration.ofSeconds(2));
        ExecutionControl child = ExecutionControl.childUnbounded(parent);
        assertThat(parent.isCancelled()).isFalse();
        assertThat(child.isCancelled()).isFalse();
        assertThat(parent.isExpired()).isFalse();
        assertThat(child.isExpired()).isFalse();
        assertThat(parent.remainingNanos().orElseThrow()).isPositive();

        long deadline = parent.deadlineNanos().orElseThrow();
        long remaining;
        while ((remaining = deadline - System.nanoTime()) > 0L) {
            LockSupport.parkNanos(Math.min(remaining, 10_000_000L));
        }

        assertThat(parent.isExpired()).isTrue();
        assertThat(child.isCancelled()).isTrue();
        assertThat(child.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.PARENT));
        assertThat(child.hasParentRegistration()).isFalse();
    }

    @Test
    void earlierChildDeadlineWinsWhenBothElapsedAndUnobservedButPreservesAlreadyRecordedParentCancellation() {
        long now = System.nanoTime();
        long childDeadline = now - 10_000L;
        long laterParentDeadline = now - 5_000L;

        // 1. Both elapsed and parent unobserved: strictly earlier child deadline records LOCAL
        ExecutionControl unobservedParent = ExecutionControl.withDeadlineNanos(laterParentDeadline);
        ExecutionControl localChild = ExecutionControl.childWithDeadlineNanos(unobservedParent, childDeadline);
        assertThat(localChild.isParentDeadlineOwned()).isFalse();
        assertThat(localChild.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.LOCAL));
        assertThat(localChild.hasParentRegistration()).isFalse();
        assertThat(unobservedParent.listenerCount()).isZero();

        // 2. Parent deadline already observed and recorded before child creation: PARENT propagates
        ExecutionControl observedParent = ExecutionControl.withDeadlineNanos(laterParentDeadline);
        assertThat(observedParent.isExpired()).isTrue();
        ExecutionControl childOfObserved = ExecutionControl.childWithDeadlineNanos(observedParent, childDeadline);
        assertThat(childOfObserved.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.DEADLINE_EXCEEDED, CancellationSource.PARENT));
        assertThat(childOfObserved.hasParentRegistration()).isFalse();

        // 3. Parent already cancelled for WORKER_SHUTDOWN before child creation: WORKER_SHUTDOWN/PARENT propagates
        ExecutionControl shutdownParent = ExecutionControl.withDeadlineNanos(laterParentDeadline);
        shutdownParent.cancel(CancellationReason.WORKER_SHUTDOWN);
        ExecutionControl childOfShutdown = ExecutionControl.childWithDeadlineNanos(shutdownParent, childDeadline);
        assertThat(childOfShutdown.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.WORKER_SHUTDOWN, CancellationSource.PARENT));
        assertThat(childOfShutdown.hasParentRegistration()).isFalse();
    }

    @Test
    void parentCancellationBetweenLinkDecisionAndLockAcquisitionWinsOverElapsedChildDeadline() {
        long now = System.nanoTime();
        long elapsedChildDeadline = now - 10_000L;
        long futureParentDeadline = now + 60_000_000_000L;

        ExecutionControl parent = ExecutionControl.withDeadlineNanos(futureParentDeadline);
        ExecutionControl child = ExecutionControl.childWithDeadlineNanos(
                parent,
                elapsedChildDeadline,
                () -> parent.cancel(CancellationReason.WORKER_SHUTDOWN)
        );

        assertThat(child.isParentDeadlineOwned()).isFalse();
        assertThat(child.isCancelled()).isTrue();
        assertThat(child.cancellationSnapshot())
                .contains(new CancellationInfo(CancellationReason.WORKER_SHUTDOWN, CancellationSource.PARENT));
        assertThat(child.hasParentRegistration()).isFalse();
        assertThat(parent.listenerCount()).isZero();
    }

    @Test
    void delayedParentCallbackDoesNotAllowChildLocalDeadlineToDefeatRecordedParentCancellation() throws Exception {
        ExecutionControl parent = ExecutionControl.unbounded();
        CountDownLatch firstParentCallbackStarted = new CountDownLatch(1);
        CountDownLatch releaseParentCallback = new CountDownLatch(1);

        // First listener on parent blocks before child's listener executes
        parent.onCancel(() -> {
            firstParentCallbackStarted.countDown();
            try {
                assertThat(releaseParentCallback.await(2, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        ExecutionControl child = ExecutionControl.childWithTimeout(parent, Duration.ofMillis(1));
        assertThat(child.isParentDeadlineOwned()).isFalse();
        long childDeadline = child.deadlineNanos().orElseThrow();

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> parentCancelFuture = pool.submit(() -> parent.cancel(CancellationReason.WORKER_SHUTDOWN));
            assertThat(firstParentCallbackStarted.await(2, TimeUnit.SECONDS)).isTrue();

            // Wait until child's local deadline has elapsed while parent's listener callback is still delayed
            while ((childDeadline - System.nanoTime()) > 0L) {
                Thread.onSpinWait();
            }

            // Child must observe parent's already-recorded WORKER_SHUTDOWN under parent.lock, not LOCAL DEADLINE_EXCEEDED
            assertThat(child.isExpired()).isTrue();
            assertThat(child.cancellationSnapshot())
                    .contains(new CancellationInfo(CancellationReason.WORKER_SHUTDOWN, CancellationSource.PARENT));

            releaseParentCallback.countDown();
            parentCancelFuture.get(2, TimeUnit.SECONDS);
        }

        assertThat(child.hasParentRegistration()).isFalse();
        assertThat(parent.listenerCount()).isZero();
    }

    @Test
    void parentDeadlineOwnerAndParentReferencesAreClearedOnCancellationAndExplicitClose() {
        long now = System.nanoTime();
        ExecutionControl parent = ExecutionControl.withDeadlineNanos(now + 60_000_000_000L);

        // 1. Cleared after explicit child.close() while preserving isParentDeadlineOwned()
        ExecutionControl closedChild = ExecutionControl.childWithDeadlineNanos(parent, now + 120_000_000_000L);
        assertThat(closedChild.isParentDeadlineOwned()).isTrue();
        assertThat(closedChild.hasDeadlineOwnerReference()).isTrue();
        assertThat(closedChild.hasParentReference()).isTrue();

        closedChild.close();
        assertThat(closedChild.isParentDeadlineOwned()).isTrue();
        assertThat(closedChild.hasDeadlineOwnerReference()).isFalse();
        assertThat(closedChild.hasParentReference()).isFalse();
        assertThat(closedChild.hasParentRegistration()).isFalse();

        // 2. Cleared after child cancellation (and parent-owned deadline still propagates before close)
        ExecutionControl cancelledChild = ExecutionControl.childWithDeadlineNanos(parent, now + 120_000_000_000L);
        assertThat(cancelledChild.hasDeadlineOwnerReference()).isTrue();
        cancelledChild.cancel(CancellationReason.EXPLICIT_CANCELLATION);
        assertThat(cancelledChild.isParentDeadlineOwned()).isTrue();
        assertThat(cancelledChild.hasDeadlineOwnerReference()).isFalse();
        assertThat(cancelledChild.hasParentReference()).isFalse();
        assertThat(cancelledChild.hasParentRegistration()).isFalse();
        assertThat(parent.listenerCount()).isZero();
    }

    @Test
    void simultaneousLeaseLossAndDeadlineExpirationNeverOverwritesOrInvokesListenerTwice() throws Exception {
        for (int round = 0; round < 50; round++) {
            ExecutionControl control = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000L);
            AtomicInteger listenerCalls = new AtomicInteger();
            control.onCancel(listenerCalls::incrementAndGet);

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                Future<?> leaseLossTask = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    control.cancel(CancellationReason.LEASE_LOST);
                    return null;
                });
                Future<?> deadlineTask = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    control.triggerDeadlineIfExpired();
                    return null;
                });
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                leaseLossTask.get(2, TimeUnit.SECONDS);
                deadlineTask.get(2, TimeUnit.SECONDS);
            }

            assertThat(control.isCancelled()).isTrue();
            assertThat(listenerCalls.get()).isEqualTo(1);
            CancellationInfo snapshot = control.cancellationSnapshot().orElseThrow();
            assertThat(snapshot.source()).isEqualTo(CancellationSource.LOCAL);
            assertThat(snapshot.reason()).isIn(CancellationReason.LEASE_LOST, CancellationReason.DEADLINE_EXCEEDED);

            // Subsequent calls from either path must not overwrite the winning reason or re-invoke callbacks
            CancellationReason winner = snapshot.reason();
            control.cancel(CancellationReason.LEASE_LOST);
            control.triggerDeadlineIfExpired();
            control.cancel(CancellationReason.WORKER_SHUTDOWN);
            assertThat(control.cancellationReason()).contains(winner);
            assertThat(listenerCalls.get()).isEqualTo(1);
        }
    }

    @Test
    void simultaneousWorkerShutdownAndDeadlineExpirationPreserveSingleReasonAndSingleCallback() throws Exception {
        for (int round = 0; round < 50; round++) {
            ExecutionControl parent = ExecutionControl.unbounded();
            ExecutionControl child = ExecutionControl.childWithDeadlineNanos(parent, System.nanoTime() - 1_000L);
            AtomicInteger childCalls = new AtomicInteger();
            child.onCancel(childCalls::incrementAndGet);

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                Future<?> shutdownTask = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    parent.cancel(CancellationReason.WORKER_SHUTDOWN);
                    return null;
                });
                Future<?> deadlineTask = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    child.triggerDeadlineIfExpired();
                    return null;
                });
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                shutdownTask.get(2, TimeUnit.SECONDS);
                deadlineTask.get(2, TimeUnit.SECONDS);
            }

            assertThat(child.isCancelled()).isTrue();
            assertThat(childCalls.get()).isEqualTo(1);
            CancellationInfo snap = child.cancellationSnapshot().orElseThrow();
            if (snap.source() == CancellationSource.PARENT) {
                assertThat(snap.reason()).isEqualTo(CancellationReason.WORKER_SHUTDOWN);
            } else {
                assertThat(snap.source()).isEqualTo(CancellationSource.LOCAL);
                assertThat(snap.reason()).isEqualTo(CancellationReason.DEADLINE_EXCEEDED);
            }
            child.close();
        }
    }
}
