package com.runweave.worker;

import com.runweave.common.domain.JobType;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.InvalidJobPayloadException;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobExecutionRunnerUnitTest {

    private JobExecutionFinalizer finalizer;
    private JobLogService jobLogService;
    private JobLeaseRenewalManager leaseRenewalManager;
    private JobLeaseRenewalManager.LeaseRenewalHandle renewalHandle;

    @BeforeEach
    void setUp() {
        finalizer = mock(JobExecutionFinalizer.class);
        jobLogService = mock(JobLogService.class);
        leaseRenewalManager = mock(JobLeaseRenewalManager.class);
        renewalHandle = mock(JobLeaseRenewalManager.LeaseRenewalHandle.class);
        doReturn(renewalHandle).when(leaseRenewalManager).startRenewal(any(), any());
    }

    @Test
    void executesSelectedHandlerOutsideTransactionWithBoundedExecutionControl() {
        AtomicBoolean txActiveDuringHandler = new AtomicBoolean(true);
        AtomicReference<ExecutionControl> capturedControl = new AtomicReference<>();

        JobHandler syncHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                txActiveDuringHandler.set(TransactionSynchronizationManager.isActualTransactionActive());
                capturedControl.set(context.executionControl());
                assertThat(context.executionControl().deadlineNanos()).isPresent();
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(syncHandler)), finalizer, jobLogService, leaseRenewalManager);
        ClaimedJob claim = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeSuccess(eq(claim), any()))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.COMPLETED, claim));

        FinalizationResult result = runner.execute(claim);

        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(txActiveDuringHandler.get()).isFalse();
        assertThat(capturedControl.get()).isNotNull();
        InOrder order = inOrder(leaseRenewalManager, renewalHandle, finalizer);
        order.verify(leaseRenewalManager).startRenewal(eq(claim), any(ExecutionControl.class));
        order.verify(renewalHandle).close();
        order.verify(finalizer).finalizeSuccess(claim, Map.of("ok", true));
    }

    @Test
    void mapsUnsupportedJobTypeAndInvalidPayloadToNonRetryableFailure() {
        JobHandler invalidPayloadHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                throw new InvalidJobPayloadException("Missing source field");
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(invalidPayloadHandler)), finalizer, jobLogService, leaseRenewalManager);

        ClaimedJob unsupportedClaim = sampleClaim(JobType.HTTP_WEBHOOK, 5_000L);
        when(finalizer.finalizeFailure(eq(unsupportedClaim), anyString(), eq(false), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_DEAD_LETTERED, unsupportedClaim));
        FinalizationResult unsupportedRes = runner.execute(unsupportedClaim);
        assertThat(unsupportedRes.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);
        verify(finalizer).finalizeFailure(eq(unsupportedClaim), anyString(), eq(false), eq(false));

        ClaimedJob invalidClaim = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(invalidClaim), eq("Missing source field"), eq(false), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_DEAD_LETTERED, invalidClaim));
        FinalizationResult invalidRes = runner.execute(invalidClaim);
        assertThat(invalidRes.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);
        verify(finalizer).finalizeFailure(invalidClaim, "Missing source field", false, false);
    }

    @Test
    void mapsDeadlineExceededToTimedOutAndRedactsUnexpectedRuntimeException() {
        JobHandler deadlineHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                // Force immediate expiry check
                while (!context.executionControl().deadlineExceeded()) {
                    Thread.onSpinWait();
                }
                return JobExecutionResult.success(Map.of("ignored", true));
            }
        };

        JobHandler failingHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.REPORT_GENERATION;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                throw new RuntimeException("Boom with Authorization: Bearer secret-jwt-token");
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(deadlineHandler, failingHandler)), finalizer, jobLogService, leaseRenewalManager);

        ClaimedJob timeoutClaim = sampleClaim(JobType.DATA_SYNC, 5L);
        when(finalizer.finalizeFailure(eq(timeoutClaim), anyString(), eq(true), eq(true)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED, timeoutClaim));
        FinalizationResult timeoutRes = runner.execute(timeoutClaim);
        assertThat(timeoutRes.outcome()).isEqualTo(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED);
        verify(finalizer).finalizeFailure(eq(timeoutClaim), anyString(), eq(true), eq(true));

        ClaimedJob errorClaim = sampleClaim(JobType.REPORT_GENERATION, 5_000L);
        when(finalizer.finalizeFailure(eq(errorClaim), anyString(), anyBoolean(), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, errorClaim));
        runner.execute(errorClaim);
        verify(finalizer).finalizeFailure(
                eq(errorClaim),
                eq("RuntimeException: Boom with Authorization: Bearer [REDACTED]"),
                eq(true),
                eq(false)
        );
    }

    @Test
    void finalizerExceptionsPropagateWithoutRetryingFailureFinalization() {
        JobHandler okHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() { return JobType.DATA_SYNC; }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };
        JobHandler failHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() { return JobType.REPORT_GENERATION; }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                throw new RuntimeException("handler failed");
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(okHandler, failHandler)), finalizer, jobLogService, leaseRenewalManager);

        ClaimedJob successClaim = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeSuccess(eq(successClaim), any()))
                .thenThrow(new IllegalStateException("DB error on finalizeSuccess"));

        assertThatThrownBy(() -> runner.execute(successClaim))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("DB error on finalizeSuccess");
        verify(finalizer, never()).finalizeFailure(any(), anyString(), anyBoolean(), anyBoolean());

        ClaimedJob failureClaim = sampleClaim(JobType.REPORT_GENERATION, 5_000L);
        when(finalizer.finalizeFailure(eq(failureClaim), anyString(), eq(true), eq(false)))
                .thenThrow(new IllegalStateException("DB error on finalizeFailure"));

        assertThatThrownBy(() -> runner.execute(failureClaim))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("DB error on finalizeFailure");
        verify(finalizer, times(1)).finalizeFailure(eq(failureClaim), anyString(), eq(true), eq(false));
    }

    @Test
    void respectsParentCancellationAndDeadlineWithoutCancellingParentControl() {
        AtomicInteger handlerCalls = new AtomicInteger();
        JobHandler syncHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() { return JobType.DATA_SYNC; }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                handlerCalls.incrementAndGet();
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(syncHandler)), finalizer, jobLogService, leaseRenewalManager);

        // 1. Parent cancelled before execution -> handler never invoked
        ExecutionControl cancelledParent = ExecutionControl.unbounded();
        cancelledParent.cancel();
        ClaimedJob claim1 = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(claim1), anyString(), eq(true), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, claim1));
        runner.execute(claim1, cancelledParent);
        assertThat(handlerCalls.get()).isZero();
        verify(finalizer, never()).finalizeSuccess(eq(claim1), any());
        verify(finalizer).finalizeFailure(eq(claim1), anyString(), eq(true), eq(false));

        // 2. Parent deadline already exceeded -> TIMED_OUT without invoking handler
        ExecutionControl expiredParent = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000_000L);
        ClaimedJob claim2 = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(claim2), anyString(), eq(true), eq(true)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED, claim2));
        runner.execute(claim2, expiredParent);
        assertThat(handlerCalls.get()).isZero();
        verify(finalizer).finalizeFailure(eq(claim2), anyString(), eq(true), eq(true));

        // 3. Parent cancelled during handler execution followed by success result -> finalizeSuccess NOT called
        ExecutionControl activeParent = ExecutionControl.unbounded();
        JobHandler cancellingMidExecution = new JobHandler() {
            @Override
            public JobType getSupportedType() { return JobType.DATA_SYNC; }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                handlerCalls.incrementAndGet();
                activeParent.cancel();
                return JobExecutionResult.success(Map.of("ignored", true));
            }
        };
        JobExecutionRunner cancellingRunner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(cancellingMidExecution)), finalizer, jobLogService, leaseRenewalManager);
        ClaimedJob claim3 = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(claim3), anyString(), eq(true), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, claim3));
        cancellingRunner.execute(claim3, activeParent);
        assertThat(handlerCalls.get()).isEqualTo(1);
        verify(finalizer, never()).finalizeSuccess(eq(claim3), any());
        verify(finalizer).finalizeFailure(eq(claim3), anyString(), eq(true), eq(false));

        // 4. Closing child control after normal execution does NOT cancel parent control
        ExecutionControl healthyParent = ExecutionControl.unbounded();
        ClaimedJob claim4 = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeSuccess(eq(claim4), any()))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.COMPLETED, claim4));
        runner.execute(claim4, healthyParent);
        assertThat(healthyParent.isCancelled()).isFalse();
    }

    @Test
    void leaseLossBeforeAndDuringHandlerPreventsSuccessFinalization() {
        AtomicInteger invocations = new AtomicInteger();
        JobHandler handler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                invocations.incrementAndGet();
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };

        // 1. Lease already lost during initial synchronous renewal
        when(leaseRenewalManager.startRenewal(any(), any())).thenAnswer(invocation -> {
            ExecutionControl control = invocation.getArgument(1);
            control.cancel(CancellationReason.LEASE_LOST);
            return renewalHandle;
        });

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(handler)),
                finalizer,
                jobLogService,
                leaseRenewalManager);
        ClaimedJob claim1 = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(claim1), anyString(), anyBoolean(), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FENCED_OUT, claim1));
        runner.execute(claim1);

        assertThat(invocations.get()).isZero();
        verify(renewalHandle).close();
        verify(finalizer, never()).finalizeSuccess(eq(claim1), any());
        verify(finalizer).finalizeFailure(eq(claim1), anyString(), anyBoolean(), eq(false));

        // 2. Lease lost during handler execution before returning success
        JobHandler leaseLostMidExecution = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                context.executionControl().cancel(CancellationReason.LEASE_LOST);
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };
        doReturn(renewalHandle).when(leaseRenewalManager).startRenewal(any(), any());
        JobExecutionRunner midRunner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(leaseLostMidExecution)),
                finalizer,
                jobLogService,
                leaseRenewalManager);
        ClaimedJob claim2 = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(claim2), anyString(), anyBoolean(), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FENCED_OUT, claim2));
        midRunner.execute(claim2);

        verify(finalizer, never()).finalizeSuccess(eq(claim2), any());
        verify(finalizer).finalizeFailure(eq(claim2), anyString(), anyBoolean(), eq(false));
    }

    @Test
    void activeDeadlineWatchdogInterruptsBlockingHandlerAndCleansThreadState() throws Exception {
        AtomicBoolean finalizerInterruptedState = new AtomicBoolean(true);
        AtomicReference<ExecutionControl> capturedControl = new AtomicReference<>();
        CountDownLatch handlerEntered = new CountDownLatch(1);

        JobHandler blockingHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
                capturedControl.set(context.executionControl());
                handlerEntered.countDown();
                Thread.sleep(5_000);
                return JobExecutionResult.success(Map.of("unreachable", true));
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(blockingHandler)), finalizer, jobLogService, leaseRenewalManager);
        ClaimedJob claim = sampleClaim(JobType.DATA_SYNC, 80L);
        when(finalizer.finalizeFailure(eq(claim), anyString(), eq(true), eq(true))).thenAnswer(inv -> {
            finalizerInterruptedState.set(Thread.currentThread().isInterrupted());
            return FinalizationResult.of(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED, claim);
        });

        FinalizationResult result = runner.execute(claim);
        assertThat(handlerEntered.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED);
        assertThat(finalizerInterruptedState.get()).isFalse();
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        assertThat(capturedControl.get().cancellationReason()).contains(CancellationReason.DEADLINE_EXCEEDED);
        verify(finalizer).finalizeFailure(eq(claim), anyString(), eq(true), eq(true));
    }

    @Test
    void workerShutdownCancelsBlockingHandlerAndExternalInterruptPreservesThreadFlagAfterFinalizer() throws Exception {
        ExecutionControl parentShutdown = ExecutionControl.unbounded();
        CountDownLatch handlerEntered = new CountDownLatch(1);

        JobHandler blockingHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
                handlerEntered.countDown();
                Thread.sleep(5_000);
                return JobExecutionResult.success(Map.of());
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(blockingHandler)), finalizer, jobLogService, leaseRenewalManager);
        ClaimedJob shutdownClaim = sampleClaim(JobType.DATA_SYNC, 10_000L);
        when(finalizer.finalizeFailure(eq(shutdownClaim), eq("Job execution cancelled (WORKER_SHUTDOWN)"), eq(true), eq(false)))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, shutdownClaim));

        CountDownLatch shutdownTriggered = new CountDownLatch(1);
        Thread triggerShutdown = new Thread(() -> {
            try {
                if (handlerEntered.await(2, TimeUnit.SECONDS)) {
                    parentShutdown.cancel(CancellationReason.WORKER_SHUTDOWN);
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            } finally {
                shutdownTriggered.countDown();
            }
        });
        triggerShutdown.start();
        try {
            FinalizationResult shutdownRes = runner.execute(shutdownClaim, parentShutdown);
            assertThat(shutdownTriggered.await(2, TimeUnit.SECONDS)).isTrue();
            triggerShutdown.join(2000);
            assertThat(triggerShutdown.isAlive()).isFalse();
            assertThat(shutdownRes.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
            verify(finalizer).finalizeFailure(
                    eq(shutdownClaim), eq("Job execution cancelled (WORKER_SHUTDOWN)"), eq(true), eq(false));
        } finally {
            handlerEntered.countDown();
            runner.shutdownWatchdog();
        }

        // External thread interrupt without ExecutionControl cancellation: finalizer runs clean, flag restored afterwards
        Thread caller = Thread.currentThread();
        CountDownLatch extEntered = new CountDownLatch(1);
        CountDownLatch interrupterFinished = new CountDownLatch(1);
        AtomicBoolean finalizerSawInterrupt = new AtomicBoolean(true);
        JobHandler extBlocking = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
                extEntered.countDown();
                Thread.sleep(5_000);
                return JobExecutionResult.success(Map.of());
            }
        };
        JobExecutionRunner extRunner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(extBlocking)), finalizer, jobLogService, leaseRenewalManager);
        ClaimedJob extClaim = sampleClaim(JobType.DATA_SYNC, 10_000L);
        when(finalizer.finalizeFailure(eq(extClaim), eq("Job execution interrupted"), eq(true), eq(false)))
                .thenAnswer(inv -> {
                    finalizerSawInterrupt.set(Thread.currentThread().isInterrupted());
                    return FinalizationResult.of(FinalizationOutcome.FAILED_RETRY_SCHEDULED, extClaim);
                });

        Thread interrupter = new Thread(() -> {
            try {
                if (extEntered.await(2, TimeUnit.SECONDS)) {
                    caller.interrupt();
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            } finally {
                interrupterFinished.countDown();
            }
        });
        interrupter.start();
        try {
            FinalizationResult extRes = extRunner.execute(extClaim);
            assertThat(extRes.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
            assertThat(finalizerSawInterrupt.get()).isFalse();
            // Assert and clear the preserved interrupt flag before waiting on helper thread termination.
            assertThat(Thread.interrupted()).isTrue();
            assertThat(interrupterFinished.await(2, TimeUnit.SECONDS)).isTrue();
            interrupter.join(2000);
            assertThat(interrupter.isAlive()).isFalse();
            verify(finalizer).finalizeFailure(eq(extClaim), eq("Job execution interrupted"), eq(true), eq(false));
        } finally {
            Thread.interrupted();
            extEntered.countDown();
            interrupter.join(2000);
            extRunner.shutdownWatchdog();
        }
    }

    @Test
    void blockingHandlerOnLatchIsInterruptedByTimeoutWatchdogAndReleasesWatchdogResources() throws Exception {
        AtomicBoolean finalizerInterruptedState = new AtomicBoolean(true);
        AtomicBoolean handlerInterrupted = new AtomicBoolean(false);
        AtomicReference<ExecutionControl> capturedControl = new AtomicReference<>();
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch neverReleased = new CountDownLatch(1);

        JobHandler unpolledBlockingHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.HTTP_WEBHOOK;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
                capturedControl.set(context.executionControl());
                handlerEntered.countDown();
                try {
                    neverReleased.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    handlerInterrupted.set(true);
                    throw ex;
                }
                return JobExecutionResult.success(Map.of("unreachable", true));
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(unpolledBlockingHandler)),
                finalizer,
                jobLogService,
                leaseRenewalManager);
        try {
            ClaimedJob claim = sampleClaim(JobType.HTTP_WEBHOOK, 60L);
            when(finalizer.finalizeFailure(eq(claim), anyString(), eq(true), eq(true))).thenAnswer(inv -> {
                finalizerInterruptedState.set(Thread.currentThread().isInterrupted());
                return FinalizationResult.of(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED, claim);
            });

            FinalizationResult result = runner.execute(claim);

            assertThat(handlerEntered.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(handlerInterrupted.get()).isTrue();
            assertThat(result.outcome()).isEqualTo(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED);
            assertThat(finalizerInterruptedState.get()).isFalse();
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
            assertThat(capturedControl.get().cancellationReason()).contains(CancellationReason.DEADLINE_EXCEEDED);
            assertThat(runner.deadlineWatchdogQueueSize()).isZero();
        } finally {
            runner.shutdownWatchdog();
        }
    }

    @Test
    void completingBeforeDeadlineCancelsWatchdogTaskImmediately() {
        JobHandler fastHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                return JobExecutionResult.success(Map.of("fast", true));
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(fastHandler)),
                finalizer,
                jobLogService,
                leaseRenewalManager);
        try {
            ClaimedJob claim = sampleClaim(JobType.DATA_SYNC, 60_000L);
            when(finalizer.finalizeSuccess(eq(claim), any()))
                    .thenReturn(FinalizationResult.of(FinalizationOutcome.COMPLETED, claim));

            FinalizationResult result = runner.execute(claim);

            assertThat(result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
            assertThat(runner.deadlineWatchdogQueueSize()).isZero();
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
        } finally {
            runner.shutdownWatchdog();
        }
    }

    @Test
    void simultaneousLeaseLossAndDeadlineExpirationDuringBlockingHandlerAreDeterministic() throws Exception {
        for (int round = 0; round < 25; round++) {
            CountDownLatch handlerEntered = new CountDownLatch(1);
            CountDownLatch neverReleased = new CountDownLatch(1);
            AtomicReference<ExecutionControl> controlRef = new AtomicReference<>();
            AtomicInteger callbackInvocations = new AtomicInteger();
            AtomicBoolean finalizerSawInterrupt = new AtomicBoolean(true);

            JobHandler blockingHandler = new JobHandler() {
                @Override
                public JobType getSupportedType() {
                    return JobType.DATA_SYNC;
                }

                @Override
                public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
                    controlRef.set(context.executionControl());
                    context.executionControl().onCancel(callbackInvocations::incrementAndGet);
                    handlerEntered.countDown();
                    neverReleased.await(10, TimeUnit.SECONDS);
                    return JobExecutionResult.success(Map.of());
                }
            };

            JobExecutionRunner runner = new JobExecutionRunner(
                    new JobHandlerRegistry(List.of(blockingHandler)),
                    finalizer,
                    jobLogService,
                    leaseRenewalManager);
            try {
                ClaimedJob claim = sampleClaim(JobType.DATA_SYNC, 15L);
                when(finalizer.finalizeFailure(eq(claim), anyString(), eq(true), anyBoolean())).thenAnswer(inv -> {
                    finalizerSawInterrupt.set(Thread.currentThread().isInterrupted());
                    boolean timedOut = inv.getArgument(3);
                    FinalizationOutcome outcome = timedOut
                            ? FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED
                            : FinalizationOutcome.FAILED_RETRY_SCHEDULED;
                    return FinalizationResult.of(outcome, claim);
                });

                Thread leaseLoser = new Thread(() -> {
                    try {
                        if (handlerEntered.await(2, TimeUnit.SECONDS)) {
                            Thread.sleep(10);
                            ExecutionControl control = controlRef.get();
                            if (control != null) {
                                control.cancel(CancellationReason.LEASE_LOST);
                            }
                        }
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                });
                leaseLoser.start();

                FinalizationResult result = runner.execute(claim);
                leaseLoser.join(2_000);

                ExecutionControl control = controlRef.get();
                assertThat(control).isNotNull();
                assertThat(control.isCancelled()).isTrue();
                assertThat(callbackInvocations.get()).isEqualTo(1);
                assertThat(finalizerSawInterrupt.get()).isFalse();
                assertThat(Thread.currentThread().isInterrupted()).isFalse();
                assertThat(runner.deadlineWatchdogQueueSize()).isZero();

                CancellationReason winner = control.cancellationReason().orElseThrow();
                assertThat(winner).isIn(CancellationReason.LEASE_LOST, CancellationReason.DEADLINE_EXCEEDED);
                if (winner == CancellationReason.DEADLINE_EXCEEDED) {
                    assertThat(result.outcome()).isEqualTo(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED);
                } else {
                    assertThat(result.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
                }
            } finally {
                runner.shutdownWatchdog();
            }
        }
    }

    @Test
    void preExistingExternalInterruptOnEarlyExitIsClearedForFinalizerAndPreservedAfterward() {
        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of()),
                finalizer,
                jobLogService,
                leaseRenewalManager);
        AtomicBoolean finalizerSawInterrupt = new AtomicBoolean(true);
        ClaimedJob claim = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeFailure(eq(claim), anyString(), eq(false), eq(false))).thenAnswer(inv -> {
            finalizerSawInterrupt.set(Thread.currentThread().isInterrupted());
            return FinalizationResult.of(FinalizationOutcome.FAILED_DEAD_LETTERED, claim);
        });

        try {
            Thread.currentThread().interrupt();
            FinalizationResult result = runner.execute(claim);
            assertThat(result.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);
            assertThat(finalizerSawInterrupt.get()).isFalse();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
            runner.shutdownWatchdog();
        }
    }

    @Test
    void executingAfterWatchdogShutdownDoesNotThrowOrFailJob() {
        JobHandler okHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };

        JobExecutionRunner runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(okHandler)),
                finalizer,
                jobLogService,
                leaseRenewalManager);
        runner.shutdownWatchdog();
        ClaimedJob claim = sampleClaim(JobType.DATA_SYNC, 5_000L);
        when(finalizer.finalizeSuccess(eq(claim), any()))
                .thenReturn(FinalizationResult.of(FinalizationOutcome.COMPLETED, claim));

        FinalizationResult result = runner.execute(claim);
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(runner.deadlineWatchdogQueueSize()).isZero();
    }

    private static ClaimedJob sampleClaim(JobType jobType, long timeoutMs) {
        return new ClaimedJob(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "worker-unit-1",
                jobType,
                Map.of("source", "a", "destination", "b"),
                1,
                1L,
                UUID.randomUUID(),
                Instant.now().plusSeconds(60),
                timeoutMs
        );
    }
}
