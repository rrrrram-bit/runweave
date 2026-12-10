package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobType;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class WorkerPollerUnitTest {

    private WorkerRegistrationService registrationService;
    private JobClaimService jobClaimService;
    private JobExecutionRunner jobExecutionRunner;

    @BeforeEach
    void setUp() {
        registrationService = mock(WorkerRegistrationService.class);
        jobClaimService = mock(JobClaimService.class);
        jobExecutionRunner = mock(JobExecutionRunner.class);
        when(registrationService.getWorkerId()).thenReturn("worker-unit-1");
        when(registrationService.isRegistered()).thenReturn(true);
        when(registrationService.markOfflineIfIdle()).thenReturn(true);
    }

    @Test
    void rejectsStartBeforeRegistrationCompletes() {
        when(registrationService.isRegistered()).thenReturn(false);
        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner, properties(2, 50, 1000, 200));

        assertThatThrownBy(poller::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("registered");
        verify(jobClaimService, never()).tryClaimNext(anyString());
    }

    @Test
    void pollsImmediatelyAfterStartAndRespectsLifecyclePhaseOrdering() throws Exception {
        CountDownLatch firstPoll = new CountDownLatch(1);
        when(jobClaimService.tryClaimNext("worker-unit-1")).thenAnswer(inv -> {
            firstPoll.countDown();
            return Optional.empty();
        });

        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner, properties(2, 10_000, 1000, 200));
        assertThat(poller.getPhase()).isGreaterThan(WorkerRegistrationService.LIFECYCLE_PHASE);

        poller.start();
        try {
            assertThat(firstPoll.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(poller.isRunning()).isTrue();
        } finally {
            poller.stop();
        }
        assertThat(poller.isRunning()).isFalse();
    }

    @Test
    void boundsConcurrentExecutionsToMaxConcurrencyAcrossTwentyJobsAndReleasesPermits() throws Exception {
        int maxConcurrency = 3;
        int totalJobs = 20;
        AtomicInteger remainingJobs = new AtomicInteger(totalJobs);
        AtomicInteger concurrent = new AtomicInteger(0);
        AtomicInteger maxObserved = new AtomicInteger(0);
        CountDownLatch allExecuted = new CountDownLatch(totalJobs);
        CountDownLatch batchSaturated = new CountDownLatch(maxConcurrency);
        CountDownLatch releaseFirstBatch = new CountDownLatch(1);

        when(jobClaimService.tryClaimNext("worker-unit-1")).thenAnswer(inv -> {
            if (remainingJobs.getAndDecrement() > 0) {
                return Optional.of(sampleClaim());
            }
            return Optional.empty();
        });

        doAnswer(inv -> {
            ExecutionControl parentControl = inv.getArgument(1);
            assertThat(parentControl.isCancelled()).isFalse();
            int now = concurrent.incrementAndGet();
            maxObserved.accumulateAndGet(now, Math::max);
            batchSaturated.countDown();
            if (allExecuted.getCount() > totalJobs - maxConcurrency) {
                releaseFirstBatch.await(5, TimeUnit.SECONDS);
            }
            concurrent.decrementAndGet();
            allExecuted.countDown();
            return FinalizationResult.of(FinalizationOutcome.COMPLETED, inv.getArgument(0));
        }).when(jobExecutionRunner).execute(any(ClaimedJob.class), any(ExecutionControl.class));

        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner,
                properties(maxConcurrency, 10, 2_000, 500));

        poller.start();
        try {
            assertThat(batchSaturated.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(poller.availableCapacityPermits()).isZero();
            releaseFirstBatch.countDown();
            assertThat(allExecuted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(maxObserved.get()).isLessThanOrEqualTo(maxConcurrency);
            assertThat(poller.workerControl().isCancelled()).isFalse();
        } finally {
            poller.stop();
        }
        assertThat(poller.availableCapacityPermits()).isEqualTo(maxConcurrency);
    }

    @Test
    void emptyClaimsClaimExceptionsAndHandlerExceptionsReleaseCapacityAndContinuePolling() throws Exception {
        AtomicInteger pollCalls = new AtomicInteger();
        CountDownLatch recoveredAndExecuted = new CountDownLatch(1);
        ClaimedJob failingJob = sampleClaim();
        ClaimedJob healthyJob = sampleClaim();

        when(jobClaimService.tryClaimNext("worker-unit-1")).thenAnswer(inv -> {
            int call = pollCalls.incrementAndGet();
            if (call == 1) {
                throw new DataAccessResourceFailureException("transient DB error");
            }
            if (call == 2) {
                return Optional.of(failingJob);
            }
            if (call == 3) {
                return Optional.empty();
            }
            if (call == 4) {
                return Optional.of(healthyJob);
            }
            return Optional.empty();
        });

        doAnswer(inv -> {
            ClaimedJob job = inv.getArgument(0);
            if (job.equals(failingJob)) {
                throw new RuntimeException("finalizer failure");
            }
            recoveredAndExecuted.countDown();
            return FinalizationResult.of(FinalizationOutcome.COMPLETED, job);
        }).when(jobExecutionRunner).execute(any(ClaimedJob.class), any(ExecutionControl.class));

        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner,
                properties(1, 15, 1_000, 200));

        poller.start();
        try {
            assertThat(recoveredAndExecuted.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            poller.stop();
        }
        assertThat(poller.availableCapacityPermits()).isEqualTo(1);
    }

    @Test
    void twoPollCyclesCannotOverlap() throws Exception {
        CountDownLatch insidePoll = new CountDownLatch(1);
        CountDownLatch releasePoll = new CountDownLatch(1);
        AtomicInteger concurrentPolls = new AtomicInteger(0);
        AtomicInteger maxConcurrentPolls = new AtomicInteger(0);

        when(jobClaimService.tryClaimNext("worker-unit-1")).thenAnswer(inv -> {
            int active = concurrentPolls.incrementAndGet();
            maxConcurrentPolls.accumulateAndGet(active, Math::max);
            insidePoll.countDown();
            releasePoll.await(5, TimeUnit.SECONDS);
            concurrentPolls.decrementAndGet();
            return Optional.empty();
        });

        ScheduledExecutorService noAutoSchedule = new ScheduledThreadPoolExecutor(1);
        ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();
        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner,
                properties(1, 60_000, 1_000, 200), noAutoSchedule, exec, false);

        try {
            poller.start();
            assertThat(insidePoll.await(3, TimeUnit.SECONDS)).isTrue();

            Thread overlappingCaller = new Thread(poller::pollOnce);
            overlappingCaller.start();
            overlappingCaller.join(2_000);
            assertThat(overlappingCaller.isAlive()).isFalse();
            assertThat(maxConcurrentPolls.get()).isEqualTo(1);
        } finally {
            releasePoll.countDown();
            poller.stop();
            noAutoSchedule.shutdownNow();
            exec.shutdownNow();
        }
    }

    @Test
    void inFlightClaimWinningBeforeDrainingIsExecutedAndGracefullyDrained() throws Exception {
        CountDownLatch claimInFlight = new CountDownLatch(1);
        CountDownLatch releaseClaim = new CountDownLatch(1);
        CountDownLatch handlerStarted = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        AtomicBoolean handlerCompleted = new AtomicBoolean(false);
        ClaimedJob claimed = sampleClaim();

        when(jobClaimService.tryClaimNext("worker-unit-1")).thenAnswer(inv -> {
            claimInFlight.countDown();
            releaseClaim.await(5, TimeUnit.SECONDS);
            return Optional.of(claimed);
        });

        doAnswer(inv -> {
            handlerStarted.countDown();
            releaseHandler.await(5, TimeUnit.SECONDS);
            handlerCompleted.set(true);
            return FinalizationResult.of(FinalizationOutcome.COMPLETED, claimed);
        }).when(jobExecutionRunner).execute(any(ClaimedJob.class), any(ExecutionControl.class));

        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner,
                properties(1, 60_000, 3_000, 500));

        poller.start();
        assertThat(claimInFlight.await(3, TimeUnit.SECONDS)).isTrue();

        CountDownLatch stopFinished = new CountDownLatch(1);
        Thread stopper = new Thread(() -> {
            poller.stop();
            stopFinished.countDown();
        });
        stopper.start();

        // Allow in-flight claim to finish committing; poller must dispatch and drain it
        releaseClaim.countDown();
        assertThat(handlerStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(stopFinished.getCount()).isEqualTo(1);

        releaseHandler.countDown();
        assertThat(stopFinished.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(handlerCompleted.get()).isTrue();
        verify(registrationService).markDraining();
        verify(registrationService).markOfflineIfIdle();
    }

    @Test
    void forcedShutdownCancelsParentControlWithWorkerShutdownAndPropagatesToChildren() throws Exception {
        CountDownLatch handlerRunning = new CountDownLatch(1);
        CountDownLatch childCancelled = new CountDownLatch(1);
        AtomicReference<ExecutionControl> childRef = new AtomicReference<>();
        ClaimedJob claimed = sampleClaim();

        when(jobClaimService.tryClaimNext("worker-unit-1"))
                .thenReturn(Optional.of(claimed))
                .thenReturn(Optional.empty());

        doAnswer(inv -> {
            ExecutionControl parent = inv.getArgument(1);
            ExecutionControl child = ExecutionControl.childWithTimeout(parent, Duration.ofSeconds(30));
            childRef.set(child);
            try (AutoCloseable reg = child.onCancel(childCancelled::countDown)) {
                handlerRunning.countDown();
                childCancelled.await(5, TimeUnit.SECONDS);
            } finally {
                child.close();
            }
            return FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, claimed);
        }).when(jobExecutionRunner).execute(any(ClaimedJob.class), any(ExecutionControl.class));

        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner,
                properties(1, 60_000, 60, 1_000));

        poller.start();
        assertThat(handlerRunning.await(3, TimeUnit.SECONDS)).isTrue();
        poller.stop();

        assertThat(childCancelled.getCount()).isZero();
        assertThat(childRef.get().isCancelled()).isTrue();
        assertThat(childRef.get().cancellationReason()).contains(CancellationReason.WORKER_SHUTDOWN);
    }

    @Test
    void repeatedStartAndStopDoNotDuplicateSchedulersOrCallbacks() {
        when(jobClaimService.tryClaimNext("worker-unit-1")).thenReturn(Optional.empty());
        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, jobExecutionRunner,
                properties(1, 60_000, 500, 200));

        poller.start();
        poller.start();
        AtomicInteger callbackCount = new AtomicInteger();
        poller.stop(callbackCount::incrementAndGet);
        poller.stop(callbackCount::incrementAndGet);

        assertThat(poller.isRunning()).isFalse();
        assertThat(callbackCount.get()).isEqualTo(2);
        verify(registrationService, times(1)).markDraining();
        verify(registrationService, times(1)).markOfflineIfIdle();
    }

    @Test
    void lateCommittedClaimAfterBoundedStopWaitIsDispatchedCancelledAndTriggersDeferredCleanup() throws Exception {
        CountDownLatch claimStarted = new CountDownLatch(1);
        CountDownLatch releaseLateClaim = new CountDownLatch(1);
        CountDownLatch finalizerCalled = new CountDownLatch(1);
        CountDownLatch deferredOfflineCalled = new CountDownLatch(1);
        AtomicInteger handlerInvocations = new AtomicInteger();
        AtomicReference<ExecutionControl> observedParent = new AtomicReference<>();

        ClaimedJob lateClaim = sampleClaim();
        when(jobClaimService.tryClaimNext("worker-unit-1")).thenAnswer(inv -> {
            claimStarted.countDown();
            releaseLateClaim.await(5, TimeUnit.SECONDS);
            return Optional.of(lateClaim);
        });
        when(registrationService.markOfflineIfIdle()).thenAnswer(inv -> {
            deferredOfflineCalled.countDown();
            return true;
        });

        JobHandler neverStartedHandler = new JobHandler() {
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
        when(finalizer.finalizeFailure(eq(lateClaim), anyString(), anyBoolean(), eq(false))).thenAnswer(inv -> {
            finalizerCalled.countDown();
            return FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, lateClaim);
        });
        JobLeaseRenewalManager renewalManager = mock(JobLeaseRenewalManager.class);
        when(renewalManager.startRenewal(any(), any())).thenReturn(JobLeaseRenewalManager.LeaseRenewalHandle.noop());

        JobExecutionRunner realRunner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(neverStartedHandler)),
                finalizer,
                mock(JobLogService.class),
                renewalManager
        ) {
            @Override
            public FinalizationResult execute(ClaimedJob claimedJob, ExecutionControl parentControl) {
                observedParent.set(parentControl);
                return super.execute(claimedJob, parentControl);
            }
        };

        WorkerPoller poller = new WorkerPoller(
                registrationService, jobClaimService, realRunner,
                properties(1, 60_000, 40, 40));

        poller.start();
        assertThat(claimStarted.await(3, TimeUnit.SECONDS)).isTrue();

        // Shutdown expires grace/cleanup while claim is still in flight; stop() must return without destroying resources
        poller.stop();
        assertThat(poller.isResourcesCleanedUp()).isFalse();
        assertThat(poller.inFlightClaimCount()).isEqualTo(1);
        assertThat(poller.workerControl()).isNotNull();
        assertThat(poller.workerControl().isCancelled()).isTrue();
        assertThat(poller.workerControl().cancellationReason()).contains(CancellationReason.WORKER_SHUTDOWN);
        verify(registrationService, never()).markOfflineIfIdle();

        // Release late committed claim -> must dispatch, observe WORKER_SHUTDOWN without running handler, then clean up
        releaseLateClaim.countDown();
        assertThat(finalizerCalled.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(deferredOfflineCalled.await(3, TimeUnit.SECONDS)).isTrue();

        long quiescentDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!poller.isResourcesCleanedUp() && System.nanoTime() < quiescentDeadline) {
            Thread.onSpinWait();
        }
        assertThat(poller.isResourcesCleanedUp()).isTrue();
        assertThat(poller.inFlightClaimCount()).isZero();
        assertThat(poller.activeExecutionCount()).isZero();
        assertThat(poller.availableCapacityPermits()).isEqualTo(1);
        assertThat(poller.workerControl()).isNull();
        assertThat(observedParent.get()).isNotNull();
        assertThat(observedParent.get().cancellationReason()).contains(CancellationReason.WORKER_SHUTDOWN);
        assertThat(handlerInvocations.get()).isZero();
        verify(finalizer, never()).finalizeSuccess(any(), any());
        verify(registrationService, times(1)).markOfflineIfIdle();
    }

    private static RunWeaveProperties properties(
            int maxConcurrency,
            long pollIntervalMs,
            long graceMs,
            long cleanupMs
    ) {
        return new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(
                        maxConcurrency, pollIntervalMs, 10_000, 30, 15_000, 60_000, graceMs, cleanupMs),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 100, 60, 50),
                new RunWeaveProperties.RetryProperties(300_000),
                new RunWeaveProperties.RateLimitProperties(false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60))
        );
    }

    private static ClaimedJob sampleClaim() {
        return new ClaimedJob(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "worker-unit-1",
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
