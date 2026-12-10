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
