package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobType;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobLeaseRenewalManagerUnitTest {

    private JobRepository jobRepository;
    private RedisQueueService redisQueueService;
    private PlatformTransactionManager transactionManager;
    private ScheduledThreadPoolExecutor scheduler;
    private AtomicLong fakeNanoTime;
    private RunWeaveProperties properties;

    @BeforeEach
    void setUp() {
        jobRepository = mock(JobRepository.class);
        redisQueueService = mock(RedisQueueService.class);
        transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));

        scheduler = new ScheduledThreadPoolExecutor(2);
        scheduler.setRemoveOnCancelPolicy(true);
        fakeNanoTime = new AtomicLong(1_000_000_000L);

        properties = new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(2, 250, 10_000, 30, 50, 600),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 100, 60, 50),
                new RunWeaveProperties.RetryProperties(300_000),
                new RunWeaveProperties.RateLimitProperties(false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60))
        );
    }

    @AfterEach
    void tearDown() {
        scheduler.shutdownNow();
    }

    @Test
    void confirmedLeaseLossCancelsExecutionControlWithLeaseLost() {
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenReturn(Optional.empty());

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(control.isCancelled()).isTrue();
            assertThat(control.cancellationReason()).contains(CancellationReason.LEASE_LOST);
        }
    }

    @Test
    void transientDbFailuresRetryWithinSafetyWindowResetOnSuccessAndCancelAtCutoff() throws Exception {
        CountDownLatch recoveredLatch = new CountDownLatch(1);
        CountDownLatch cutoffLatch = new CountDownLatch(1);
        AtomicInteger callCount = new AtomicInteger();

        // Call 1 (initial): success at t=1s
        // Call 2 (scheduled): transient DB failure at t=1.2s (within 550ms safety window -> retry)
        // Call 3 (scheduled): success at t=1.4s -> resets lastConfirmedNanos!
        // Call 4 (scheduled): transient DB failure at t=1.7s (300ms since reset < 550ms -> still retries!)
        // Call 5 (scheduled): transient DB failure at t=2.0s (600ms since reset >= 550ms -> LEASE_LOST!)
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenAnswer(inv -> {
                    int call = callCount.incrementAndGet();
                    if (call == 1) {
                        return Optional.of(Instant.now().plusSeconds(10));
                    }
                    if (call == 2) {
                        fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(200));
                        throw new DataAccessResourceFailureException("transient 1");
                    }
                    if (call == 3) {
                        fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(200));
                        recoveredLatch.countDown();
                        return Optional.of(Instant.now().plusSeconds(10));
                    }
                    if (call == 4) {
                        fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(300));
                        throw new DataAccessResourceFailureException("transient 2");
                    }
                    fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(300));
                    cutoffLatch.countDown();
                    throw new DataAccessResourceFailureException("transient 3");
                });

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(recoveredLatch.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(cutoffLatch.await(3, TimeUnit.SECONDS)).isTrue();
            // Wait briefly for cancel to propagate
            long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (!control.isCancelled() && System.nanoTime() < waitDeadline) {
                Thread.onSpinWait();
            }
            assertThat(control.isCancelled()).isTrue();
            assertThat(control.cancellationReason()).contains(CancellationReason.LEASE_LOST);
        }
    }

    @Test
    void noOverlappingRenewalsAndClosingHandleStopsFutureTasks() throws Exception {
        AtomicInteger concurrentInFlight = new AtomicInteger();
        AtomicInteger maxObservedConcurrent = new AtomicInteger();
        CountDownLatch twoRenewalsDone = new CountDownLatch(2);

        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenAnswer(inv -> {
                    int inFlight = concurrentInFlight.incrementAndGet();
                    maxObservedConcurrent.accumulateAndGet(inFlight, Math::max);
                    try {
                        Thread.sleep(60);
                    } finally {
                        concurrentInFlight.decrementAndGet();
                    }
                    twoRenewalsDone.countDown();
                    return Optional.of(Instant.now().plusSeconds(10));
                });

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        var handle = manager.startRenewal(sampleClaim("w1"), control);
        assertThat(twoRenewalsDone.await(3, TimeUnit.SECONDS)).isTrue();
        handle.close();

        int countAtClose = (int) (2 - twoRenewalsDone.getCount());
        assertThat(maxObservedConcurrent.get()).isEqualTo(1);
        assertThat(scheduler.getQueue()).isEmpty();
        assertThat(countAtClose).isGreaterThanOrEqualTo(2);
    }

    @Test
    void redisFailureAfterSuccessfulPostgresRenewalDoesNotCancelExecution() throws Exception {
        CountDownLatch redisAttempted = new CountDownLatch(1);
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenReturn(Optional.of(Instant.now().plusSeconds(10)));
        doAnswer(inv -> {
            redisAttempted.countDown();
            throw new RedisConnectionFailureException("Redis down");
        }).when(redisQueueService).registerLease(any(), any(), anyLong());

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(redisAttempted.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(control.isCancelled()).isFalse();
        } finally {
            manager.close();
        }
        assertThat(manager.redisMirrorExecutor().isShutdown()).isTrue();
    }

    @Test
    void enforcesMaxConcurrencyAcrossIndependentJobs() {
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenReturn(Optional.of(Instant.now().plusSeconds(10)));

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl c1 = ExecutionControl.unbounded();
        ExecutionControl c2 = ExecutionControl.unbounded();
        ExecutionControl c3 = ExecutionControl.unbounded();

        try (var h1 = manager.startRenewal(sampleClaim("w1"), c1);
             var h2 = manager.startRenewal(sampleClaim("w2"), c2);
             var h3 = manager.startRenewal(sampleClaim("w3"), c3)) {
            assertThat(c1.isCancelled()).isFalse();
            assertThat(c2.isCancelled()).isFalse();
            assertThat(c3.isCancelled()).isTrue();
            assertThat(c3.cancellationReason()).contains(CancellationReason.LEASE_LOST);
        } finally {
            manager.close();
        }
    }

    @Test
    void initialRenewalEmptyOrTransientDbFailureFailsClosedAndPreventsHandlerExecution() {
        AtomicInteger handlerInvocations = new AtomicInteger();
        JobHandler handler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                handlerInvocations.incrementAndGet();
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };
        JobExecutionFinalizer finalizer = mock(JobExecutionFinalizer.class);
        JobLogService jobLogService = mock(JobLogService.class);

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);
        try {
            JobExecutionRunner runner = new JobExecutionRunner(
                    new JobHandlerRegistry(List.of(handler)),
                    finalizer,
                    jobLogService,
                    manager);

            // 1. Empty initial renewal -> handler never invoked
            when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                    .thenReturn(Optional.empty());
            ClaimedJob emptyClaim = sampleClaim("w1");
            when(finalizer.finalizeFailure(eq(emptyClaim), anyString(), anyBoolean(), eq(false)))
                    .thenReturn(FinalizationResult.of(FinalizationOutcome.FENCED_OUT, emptyClaim));
            runner.execute(emptyClaim);

            // 2. Initial DataAccessException -> handler never invoked, no periodic task scheduled
            doThrow(new DataAccessResourceFailureException("DB transient"))
                    .when(jobRepository).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());
            ClaimedJob dataAccessClaim = sampleClaim("w1");
            when(finalizer.finalizeFailure(eq(dataAccessClaim), anyString(), anyBoolean(), eq(false)))
                    .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, dataAccessClaim));
            runner.execute(dataAccessClaim);

            // 3. Initial TransactionException -> handler never invoked, no periodic task scheduled
            doThrow(new CannotCreateTransactionException("Cannot open tx"))
                    .when(jobRepository).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());
            ClaimedJob txClaim = sampleClaim("w1");
            when(finalizer.finalizeFailure(eq(txClaim), anyString(), anyBoolean(), eq(false)))
                    .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, txClaim));
            runner.execute(txClaim);

            assertThat(handlerInvocations.get()).isZero();
            assertThat(scheduler.getQueue()).isEmpty();
            verify(finalizer, never()).finalizeSuccess(any(), any());
            verify(finalizer).finalizeFailure(eq(emptyClaim), anyString(), anyBoolean(), eq(false));
            verify(finalizer).finalizeFailure(eq(dataAccessClaim), anyString(), anyBoolean(), eq(false));
            verify(finalizer).finalizeFailure(eq(txClaim), anyString(), anyBoolean(), eq(false));
        } finally {
            manager.close();
        }
    }

    @Test
    void blockedRedisMirrorDoesNotBlockInitialRenewalAndCleansUpExecutor() throws Exception {
        CountDownLatch redisEntered = new CountDownLatch(1);
        CountDownLatch releaseRedis = new CountDownLatch(1);
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenReturn(Optional.of(Instant.now().plusSeconds(10)));
        doAnswer(inv -> {
            redisEntered.countDown();
            releaseRedis.await(5, TimeUnit.SECONDS);
            return null;
        }).when(redisQueueService).registerLease(any(), any(), anyLong());

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(control.isCancelled()).isFalse();
            assertThat(redisEntered.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            releaseRedis.countDown();
            manager.close();
        }
        assertThat(manager.redisMirrorExecutor().isShutdown()).isTrue();
        assertThat(manager.redisMirrorExecutor().isTerminated()).isTrue();
    }

    @Test
    void fatalErrorPropagatesFromImmediateAndScheduledRenewalWhileCancellingAndReleasingSlot() throws Exception {
        // 1. Immediate Error propagates, cancels ExecutionControl, and releases reserved concurrency slot
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenThrow(new AssertionError("fatal immediate error"));

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);
        try {
            ExecutionControl immediateControl = ExecutionControl.unbounded();
            assertThatThrownBy(() -> manager.startRenewal(sampleClaim("w1"), immediateControl))
                    .isInstanceOf(AssertionError.class)
                    .hasMessage("fatal immediate error");
            assertThat(immediateControl.isCancelled()).isTrue();
            assertThat(immediateControl.cancellationReason()).contains(CancellationReason.LEASE_LOST);

            // Prove slot was released by claiming up to maxConcurrency (2) afterward
            AtomicInteger scheduledCalls = new AtomicInteger();
            CountDownLatch scheduledErrorThrown = new CountDownLatch(1);
            doAnswer(inv -> {
                        int call = scheduledCalls.incrementAndGet();
                        if (call <= 2) {
                            return Optional.of(Instant.now().plusSeconds(10));
                        }
                        scheduledErrorThrown.countDown();
                        throw new AssertionError("fatal scheduled error");
                    }).when(jobRepository).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());

            ExecutionControl c1 = ExecutionControl.unbounded();
            ExecutionControl c2 = ExecutionControl.unbounded();
            try (var h1 = manager.startRenewal(sampleClaim("w1"), c1);
                 var h2 = manager.startRenewal(sampleClaim("w2"), c2)) {
                assertThat(c1.isCancelled()).isFalse();
                assertThat(c2.isCancelled()).isFalse();
                assertThat(scheduledErrorThrown.await(3, TimeUnit.SECONDS)).isTrue();

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (!c1.isCancelled() && !c2.isCancelled() && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                assertThat(c1.isCancelled() || c2.isCancelled()).isTrue();
            }
            int callsAfterCancel = scheduledCalls.get();
            Thread.sleep(150);
            assertThat(scheduledCalls.get()).isEqualTo(callsAfterCancel);
        } finally {
            manager.close();
        }
    }

    @Test
    void conservativePreOperationTimestampUsedForLaterTransientEvaluation() throws Exception {
        CountDownLatch cutoffLatch = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();

        // Safety window is 550ms (600ms lease - 50ms interval).
        // Call 1 (initial): starts at t=1000ms, slow DB call advances clock by 300ms to t=1300ms (< 550ms).
        //   Conservative anchor must be 1000ms (pre-DB), NOT 1300ms (post-DB).
        // Call 2 (scheduled): runs at t=1550ms (+250ms) and throws transient DB error.
        //   Elapsed since conservative 1000ms is 550ms >= 550ms -> must cancel with LEASE_LOST!
        doAnswer(inv -> {
            int call = calls.incrementAndGet();
            if (call == 1) {
                fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(300));
                return Optional.of(Instant.now().plusSeconds(10));
            }
            fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
            cutoffLatch.countDown();
            throw new DataAccessResourceFailureException("transient after slow renewal");
        }).when(jobRepository).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(cutoffLatch.await(3, TimeUnit.SECONDS)).isTrue();
            long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (!control.isCancelled() && System.nanoTime() < waitDeadline) {
                Thread.onSpinWait();
            }
            assertThat(control.isCancelled()).isTrue();
            assertThat(control.cancellationReason()).contains(CancellationReason.LEASE_LOST);
        } finally {
            manager.close();
        }
    }

    @Test
    void excessivelyDelayedSuccessfulInitialRenewalIsRejectedAndHandlerNeverInvoked() {
        AtomicInteger handlerInvocations = new AtomicInteger();
        JobHandler handler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                handlerInvocations.incrementAndGet();
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };
        JobExecutionFinalizer finalizer = mock(JobExecutionFinalizer.class);
        JobLogService jobLogService = mock(JobLogService.class);

        // Initial DB call succeeds, but takes 600ms >= 550ms safety window
        doAnswer(inv -> {
            fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(600));
            return Optional.of(Instant.now().plusSeconds(10));
        }).when(jobRepository).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);
        try {
            JobExecutionRunner runner = new JobExecutionRunner(
                    new JobHandlerRegistry(List.of(handler)),
                    finalizer,
                    jobLogService,
                    manager);
            ClaimedJob claim = sampleClaim("w1");
            when(finalizer.finalizeFailure(eq(claim), anyString(), anyBoolean(), eq(false)))
                    .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, claim));

            runner.execute(claim);

            assertThat(handlerInvocations.get()).isZero();
            assertThat(scheduler.getQueue()).isEmpty();
            verify(finalizer, never()).finalizeSuccess(any(), any());
            verify(finalizer).finalizeFailure(eq(claim), anyString(), anyBoolean(), eq(false));
        } finally {
            manager.close();
        }
    }

    @Test
    void excessivelyDelayedSuccessfulPeriodicRenewalTriggersLeaseLost() throws Exception {
        CountDownLatch slowPeriodicDone = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();

        doAnswer(inv -> {
            int call = calls.incrementAndGet();
            if (call == 1) {
                return Optional.of(Instant.now().plusSeconds(10));
            }
            fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(550));
            slowPeriodicDone.countDown();
            return Optional.of(Instant.now().plusSeconds(10));
        }).when(jobRepository).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(slowPeriodicDone.await(3, TimeUnit.SECONDS)).isTrue();
            long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (!control.isCancelled() && System.nanoTime() < waitDeadline) {
                Thread.onSpinWait();
            }
            assertThat(control.isCancelled()).isTrue();
            assertThat(control.cancellationReason()).contains(CancellationReason.LEASE_LOST);
            assertThat(calls.get()).isEqualTo(2);
        } finally {
            manager.close();
        }
    }

    @Test
    void doesNotRenewLeaseAfterExecutionDeadlineExpires() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1);
        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                scheduler, System::nanoTime, false);

        ExecutionControl expiredControl = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000L);
        try (var ignored = manager.startRenewal(sampleClaim("w1"), expiredControl)) {
            assertThat(expiredControl.isCancelled()).isTrue();
            assertThat(expiredControl.cancellationReason()).contains(CancellationReason.DEADLINE_EXCEEDED);
            verify(jobRepository, never()).renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong());
        } finally {
            manager.close();
            scheduler.shutdownNow();
        }
    }

    @Test
    void stopsRenewingAndSkipsRedisMirrorWhenDeadlineExpiresDuringPeriodicRenewal() throws Exception {
        ScheduledThreadPoolExecutor localScheduler = new ScheduledThreadPoolExecutor(1);
        localScheduler.setRemoveOnCancelPolicy(true);

        // Use a control with tight deadline so periodic tick observes expiry while DB renewal is in flight
        ExecutionControl tightControl = ExecutionControl.withDeadlineNanos(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(120));
        CountDownLatch expiredInFlightDone = new CountDownLatch(1);
        AtomicInteger tightCalls = new AtomicInteger();
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenAnswer(inv -> {
                    int call = tightCalls.incrementAndGet();
                    if (call == 2) {
                        long dl = tightControl.deadlineNanos().orElseThrow();
                        long rem;
                        while ((rem = dl - System.nanoTime()) > 0L) {
                            java.util.concurrent.locks.LockSupport.parkNanos(Math.min(rem, 10_000_000L));
                        }
                        expiredInFlightDone.countDown();
                    }
                    return Optional.of(Instant.now().plusSeconds(10));
                });

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                localScheduler, System::nanoTime, false);
        try (var handle = manager.startRenewal(sampleClaim("w1"), tightControl)) {
            assertThat(expiredInFlightDone.await(3, TimeUnit.SECONDS)).isTrue();
            long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while ((!tightControl.isCancelled() || !localScheduler.getQueue().isEmpty()) && System.nanoTime() < waitEnd) {
                Thread.onSpinWait();
            }
            assertThat(tightControl.cancellationReason()).contains(CancellationReason.DEADLINE_EXCEEDED);
            assertThat(localScheduler.getQueue()).isEmpty();
            // First renewal mirrored once, second call saw expired deadline and skipped Redis mirror
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(60));
            assertThat(tightCalls.get()).isEqualTo(2);
            verify(redisQueueService, org.mockito.Mockito.times(1)).registerLease(any(), any(), anyLong());
        } finally {
            manager.close();
            localScheduler.shutdownNow();
        }
    }

    @Test
    void transientDbFailureAfterDeadlineExpirationStopsSchedulingImmediately() throws Exception {
        ScheduledThreadPoolExecutor localScheduler = new ScheduledThreadPoolExecutor(1);
        localScheduler.setRemoveOnCancelPolicy(true);

        ExecutionControl tightControl = ExecutionControl.withDeadlineNanos(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(120));
        CountDownLatch transientAfterExpiry = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenAnswer(inv -> {
                    int call = calls.incrementAndGet();
                    if (call == 2) {
                        long dl = tightControl.deadlineNanos().orElseThrow();
                        long rem;
                        while ((rem = dl - System.nanoTime()) > 0L) {
                            java.util.concurrent.locks.LockSupport.parkNanos(Math.min(rem, 10_000_000L));
                        }
                        transientAfterExpiry.countDown();
                        throw new DataAccessResourceFailureException("transient after expiry");
                    }
                    return Optional.of(Instant.now().plusSeconds(10));
                });

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager,
                localScheduler, System::nanoTime, false);
        try (var ignored = manager.startRenewal(sampleClaim("w1"), tightControl)) {
            assertThat(transientAfterExpiry.await(3, TimeUnit.SECONDS)).isTrue();
            long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while ((!tightControl.isCancelled() || !localScheduler.getQueue().isEmpty()) && System.nanoTime() < waitEnd) {
                Thread.onSpinWait();
            }
            assertThat(tightControl.cancellationReason()).contains(CancellationReason.DEADLINE_EXCEEDED);
            assertThat(localScheduler.getQueue()).isEmpty();
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(80));
            assertThat(calls.get()).isEqualTo(2);
        } finally {
            manager.close();
            localScheduler.shutdownNow();
        }
    }

    @Test
    void slowTransientDbFailureSchedulesRetryWithinRemainingSafetyWindowInsteadOfFullInterval() {
        // renewalInterval = 15,000ms, leaseDuration = 60,000ms -> safetyWindow = 45,000ms
        RunWeaveProperties longWindowProps = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(2, 250, 10_000, 30, 15_000, 60_000),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );

        java.util.List<Long> scheduledDelaysMs = new java.util.ArrayList<>();
        java.util.List<Runnable> scheduledRunnables = new java.util.ArrayList<>();
        ScheduledThreadPoolExecutor controlledExecutor = mock(ScheduledThreadPoolExecutor.class);
        when(controlledExecutor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                .thenAnswer(inv -> {
                    Runnable r = inv.getArgument(0);
                    long delay = inv.getArgument(1);
                    TimeUnit unit = inv.getArgument(2);
                    scheduledRunnables.add(r);
                    scheduledDelaysMs.add(unit.toMillis(delay));
                    return mock(ScheduledFuture.class);
                });

        AtomicInteger calls = new AtomicInteger();
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenAnswer(inv -> {
                    int c = calls.incrementAndGet();
                    if (c == 1) {
                        // Initial renewal at t = 1_000ms completes immediately
                        return Optional.of(Instant.now().plusSeconds(60));
                    }
                    if (c == 2) {
                        // Tick 1 at t = 16_000ms experiences a 25,000ms DB stall -> fails at t = 41_000ms
                        // Elapsed since lastConfirmed (1_000ms) = 40,000ms; remaining safety = 5,000ms (< 15,000ms interval!)
                        fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(25_000));
                        throw new DataAccessResourceFailureException("slow transient DB outage");
                    }
                    // Retry completes cleanly before safety cutoff -> resets lastConfirmedNanos
                    fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(200));
                    return Optional.of(Instant.now().plusSeconds(60));
                });

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, longWindowProps, transactionManager,
                controlledExecutor, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var ignored = manager.startRenewal(sampleClaim("w1"), control)) {
            assertThat(control.isCancelled()).isFalse();
            assertThat(scheduledDelaysMs).containsExactly(15_000L);

            // Advance clock to first scheduled tick (t = 16_000ms) and invoke it
            fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(15_000));
            scheduledRunnables.get(0).run();

            // Must NOT wait full 15,000ms past the 45,000ms safety deadline; retries in <= remaining/2 (2,500ms)
            assertThat(control.isCancelled()).isFalse();
            assertThat(scheduledDelaysMs).hasSize(2);
            assertThat(scheduledDelaysMs.get(1)).isEqualTo(2_500L);

            // Advance clock by 2,500ms (t = 43_500ms < 46_000ms safety deadline) and execute recovery tick
            fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(2_500));
            scheduledRunnables.get(1).run();

            assertThat(control.isCancelled()).isFalse();
            assertThat(scheduledDelaysMs).hasSize(3);
            assertThat(scheduledDelaysMs.get(2)).isEqualTo(15_000L);
        } finally {
            manager.close();
        }
    }

    @Test
    void transientFailureConsumingFullRemainingSafetyWindowCancelsAtBoundaryWithoutRescheduling() {
        RunWeaveProperties longWindowProps = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(2, 250, 10_000, 30, 15_000, 60_000),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );

        java.util.List<Runnable> scheduledRunnables = new java.util.ArrayList<>();
        ScheduledThreadPoolExecutor controlledExecutor = mock(ScheduledThreadPoolExecutor.class);
        when(controlledExecutor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                .thenAnswer(inv -> {
                    scheduledRunnables.add(inv.getArgument(0));
                    return mock(ScheduledFuture.class);
                });

        AtomicInteger calls = new AtomicInteger();
        when(jobRepository.renewLeaseFenced(any(), any(), any(), anyLong(), any(), anyLong()))
                .thenAnswer(inv -> {
                    if (calls.incrementAndGet() == 1) {
                        return Optional.of(Instant.now().plusSeconds(60));
                    }
                    // Stall crosses exact 45,000ms safety boundary
                    fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(30_000));
                    throw new DataAccessResourceFailureException("stalled past cutoff");
                });

        JobLeaseRenewalManager manager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, longWindowProps, transactionManager,
                controlledExecutor, fakeNanoTime::get, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var ignored = manager.startRenewal(sampleClaim("w1"), control)) {
            fakeNanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(15_000));
            scheduledRunnables.get(0).run();

            assertThat(control.isCancelled()).isTrue();
            assertThat(control.cancellationReason()).contains(CancellationReason.LEASE_LOST);
            assertThat(scheduledRunnables).hasSize(1);
        } finally {
            manager.close();
        }
    }

    private static ClaimedJob sampleClaim(String workerId) {
        return new ClaimedJob(
                UUID.randomUUID(),
                UUID.randomUUID(),
                workerId,
                JobType.DATA_SYNC,
                Map.of("source", "a", "destination", "b"),
                1,
                1L,
                UUID.randomUUID(),
                Instant.now().plusSeconds(60),
                5_000L
        );
    }
}
