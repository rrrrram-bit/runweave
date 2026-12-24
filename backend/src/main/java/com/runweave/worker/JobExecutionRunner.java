package com.runweave.worker;

import com.runweave.common.security.LogRedactor;
import com.runweave.worker.handler.CancellationInfo;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.InvalidJobPayloadException;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
import com.runweave.worker.handler.UnsupportedJobTypeException;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Orchestrates handler resolution, bounded {@link ExecutionControl} setup, non-transactional
 * handler execution, best-effort execution logging, and fenced finalization.
 */
@Service
@Profile({"worker", "all"})
public class JobExecutionRunner {

    private static final Logger log = LoggerFactory.getLogger(JobExecutionRunner.class);

    private final JobHandlerRegistry handlerRegistry;
    private final JobExecutionFinalizer finalizer;
    private final JobLogService jobLogService;
    private final JobLeaseRenewalManager leaseRenewalManager;
    private final ScheduledThreadPoolExecutor deadlineWatchdog;

    public JobExecutionRunner(
            JobHandlerRegistry handlerRegistry,
            JobExecutionFinalizer finalizer,
            JobLogService jobLogService,
            JobLeaseRenewalManager leaseRenewalManager
    ) {
        this.handlerRegistry = Objects.requireNonNull(handlerRegistry, "handlerRegistry must not be null");
        this.finalizer = Objects.requireNonNull(finalizer, "finalizer must not be null");
        this.jobLogService = Objects.requireNonNull(jobLogService, "jobLogService must not be null");
        this.leaseRenewalManager = Objects.requireNonNull(leaseRenewalManager, "leaseRenewalManager must not be null");
        this.deadlineWatchdog = createDeadlineWatchdog();
    }

    private static ScheduledThreadPoolExecutor createDeadlineWatchdog() {
        ScheduledThreadPoolExecutor exec = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "runweave-execution-deadline");
            t.setDaemon(true);
            return t;
        });
        exec.setRemoveOnCancelPolicy(true);
        return exec;
    }

    @PreDestroy
    void shutdownWatchdog() {
        deadlineWatchdog.shutdownNow();
    }

    public FinalizationResult execute(ClaimedJob claimedJob) {
        return execute(claimedJob, null);
    }

    public FinalizationResult execute(ClaimedJob claimedJob, ExecutionControl parentControl) {
        Objects.requireNonNull(claimedJob, "claimedJob must not be null");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(
                    "JobExecutionRunner.execute() must not be called inside an active database transaction");
        }

        ExecutionControl executionControl = parentControl != null
                ? ExecutionControl.childWithTimeout(parentControl, Duration.ofMillis(claimedJob.timeoutMs()))
                : ExecutionControl.withTimeout(Duration.ofMillis(claimedJob.timeoutMs()));

        JobLogService.ExecutionLogBatchScope logBatchScope =
                jobLogService.openExecutionLogBatch(claimedJob.executionId());
        boolean preserveExternalInterrupt = false;
        try {
            HandlerOutcome outcome;
            try (executionControl;
                 JobLeaseRenewalManager.LeaseRenewalHandle renewalHandle =
                         leaseRenewalManager.startRenewal(claimedJob, executionControl)) {
                jobLogService.infoBestEffort(
                        claimedJob.executionId(),
                        "Starting execution attempt " + claimedJob.attemptNumber() + " for job " + claimedJob.jobId(),
                        Map.of(
                                "jobId", claimedJob.jobId().toString(),
                                "jobType", claimedJob.jobType().name(),
                                "attemptNumber", claimedJob.attemptNumber(),
                                "timeoutMs", claimedJob.timeoutMs()
                        )
                );

                outcome = executeHandlerOnly(claimedJob, executionControl);
            }

            // Finalization runs outside the handler try/catch so finalizer DB exceptions propagate unchanged.
            boolean residualInterrupt = Thread.interrupted();
            preserveExternalInterrupt = outcome.externalInterrupt()
                    || (residualInterrupt && !executionControl.isCancelled());
            FinalizationResult finalized = outcome.success()
                    ? finalizer.finalizeSuccess(claimedJob, outcome.resultSummary())
                    : finalizer.finalizeFailure(claimedJob, outcome.errorMessage(), outcome.retryable(), outcome.timedOut());
            if (!finalized.fencedOut()) {
                leaseRenewalManager.removeLeaseMirrorQuietly(claimedJob);
            }
            logTerminalOutcome(claimedJob, finalized);
            return finalized;
        } finally {
            closeLogBatchQuietly(claimedJob, logBatchScope);
            if (preserveExternalInterrupt) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void closeLogBatchQuietly(ClaimedJob claimedJob, JobLogService.ExecutionLogBatchScope scope) {
        if (scope == null) {
            return;
        }
        try {
            scope.close();
        } catch (RuntimeException ex) {
            log.warn("Best-effort execution log batch flush failed for execution {}: {}",
                    claimedJob.executionId(), ex.getClass().getSimpleName());
        }
    }

    private HandlerOutcome executeHandlerOnly(ClaimedJob claimedJob, ExecutionControl executionControl) {
        if (isCancelledOrExpired(executionControl)) {
            return cancelledOutcome(claimedJob, executionControl);
        }

        JobHandler handler;
        try {
            handler = handlerRegistry.getHandler(claimedJob.jobType());
        } catch (UnsupportedJobTypeException ex) {
            return HandlerOutcome.failure(ex.getMessage(), false, false);
        }

        JobExecutionContext context = new JobExecutionContext(
                claimedJob.jobId(),
                claimedJob.executionId(),
                claimedJob.attemptNumber(),
                claimedJob.payload(),
                executionControl,
                claimedJob.leaseEpoch(),
                claimedJob.idempotencyKey()
        );

        Thread executingThread = Thread.currentThread();
        Object interruptLock = new Object();
        AtomicBoolean interruptScopeActive = new AtomicBoolean(true);
        AutoCloseable interruptRegistration = executionControl.onCancel(() -> {
            synchronized (interruptLock) {
                if (interruptScopeActive.get()) {
                    executingThread.interrupt();
                }
            }
        });
        DeadlineWatchdogHandle watchdogHandle = new DeadlineWatchdogHandle();
        boolean externalInterruptObserved = false;
        try {
            watchdogHandle = scheduleDeadlineWatchdog(executionControl);
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            JobExecutionResult result = handler.execute(context);
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            if (Thread.interrupted()) {
                externalInterruptObserved = true;
                return HandlerOutcome.externalInterrupt("Job execution interrupted");
            }
            if (result == null) {
                return HandlerOutcome.failure("Job handler returned null result", true, false);
            }
            if (result.success()) {
                return HandlerOutcome.success(result.resultSummary());
            }
            return HandlerOutcome.failure(result.errorMessage(), result.retryable(), false);
        } catch (InvalidJobPayloadException ex) {
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            if (Thread.interrupted()) {
                externalInterruptObserved = true;
            }
            return HandlerOutcome.failure(ex.getMessage(), false, false, externalInterruptObserved);
        } catch (InterruptedException ex) {
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            // Clear interrupt before transactional finalizer runs, re-asserted after execute() returns
            Thread.interrupted();
            return HandlerOutcome.externalInterrupt("Job execution interrupted");
        } catch (RuntimeException ex) {
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            if (Thread.interrupted()) {
                externalInterruptObserved = true;
            }
            return HandlerOutcome.failure(formatSafeExceptionMessage(ex), true, false, externalInterruptObserved);
        } finally {
            watchdogHandle.stop();
            try {
                interruptRegistration.close();
            } catch (Exception ignored) {
                // Best-effort listener cleanup
            }
            synchronized (interruptLock) {
                interruptScopeActive.set(false);
                if (executionControl.isCancelled()) {
                    // Clear interrupt generated by ExecutionControl cancellation so finalizer JDBC calls are unaffected
                    Thread.interrupted();
                } else if (Thread.interrupted()) {
                    // Do not leak an unhandled external interrupt flag into JDBC finalization
                    log.debug("Cleared external interrupt flag before finalizer for job {} execution {}",
                            claimedJob.jobId(), claimedJob.executionId());
                }
            }
        }
    }

    int deadlineWatchdogQueueSize() {
        return deadlineWatchdog.getQueue().size();
    }

    private DeadlineWatchdogHandle scheduleDeadlineWatchdog(ExecutionControl executionControl) {
        if (deadlineWatchdog.isShutdown()) {
            return new DeadlineWatchdogHandle();
        }
        OptionalLong remaining = executionControl.remainingNanos();
        if (remaining.isEmpty() || remaining.getAsLong() <= 0L || executionControl.isCancelled()) {
            return new DeadlineWatchdogHandle();
        }
        DeadlineWatchdogHandle handle = new DeadlineWatchdogHandle(executionControl);
        handle.schedule(remaining.getAsLong());
        return handle;
    }

    private final class DeadlineWatchdogHandle {
        private final ExecutionControl executionControl;
        private final Object handleLock = new Object();
        private final AtomicBoolean active = new AtomicBoolean(true);
        private ScheduledFuture<?> future;
        private final AutoCloseable cancelListenerRegistration;

        private DeadlineWatchdogHandle(ExecutionControl executionControl) {
            this.executionControl = executionControl;
            this.cancelListenerRegistration = executionControl.onCancel(this::stopScheduledFutureOnly);
        }

        void schedule(long delayNanos) {
            boolean rejected = false;
            synchronized (handleLock) {
                if (!active.get() || deadlineWatchdog.isShutdown() || executionControl.isCancelled()) {
                    return;
                }
                if (this.future != null) {
                    this.future.cancel(false);
                    this.future = null;
                }
                try {
                    this.future = deadlineWatchdog.schedule(
                            this::onDeadlineTimerFired, Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
                } catch (java.util.concurrent.RejectedExecutionException ex) {
                    log.debug("Execution deadline watchdog rejected task during shutdown: {}", ex.getMessage());
                    rejected = true;
                }
            }
            if (rejected) {
                stop();
            }
        }

        private void onDeadlineTimerFired() {
            if (!active.get() || deadlineWatchdog.isShutdown() || executionControl.isCancelled()) {
                return;
            }
            if (executionControl.triggerDeadlineIfExpired() || executionControl.isCancelled()) {
                return;
            }
            OptionalLong remaining = executionControl.remainingNanos();
            if (remaining.isPresent() && remaining.getAsLong() > 0L && active.get() && !executionControl.isCancelled()) {
                schedule(remaining.getAsLong());
            }
        }

        private void stopScheduledFutureOnly() {
            synchronized (handleLock) {
                if (this.future != null) {
                    this.future.cancel(false);
                    this.future = null;
                }
            }
        }

        void stop() {
            if (!active.compareAndSet(true, false)) {
                return;
            }
            stopScheduledFutureOnly();
            try {
                cancelListenerRegistration.close();
            } catch (Exception ignored) {
                // Best-effort cleanup
            }
        }

        private DeadlineWatchdogHandle() {
            this.executionControl = null;
            this.active.set(false);
            this.cancelListenerRegistration = () -> {};
        }
    }

    private static boolean isCancelledOrExpired(ExecutionControl control) {
        control.triggerDeadlineIfExpired();
        return control.isCancelled();
    }

    private static HandlerOutcome cancelledOutcome(ClaimedJob claimedJob, ExecutionControl control) {
        if (isDeadlineExceeded(control)) {
            return HandlerOutcome.failure(
                    "Job execution exceeded timeout of " + claimedJob.timeoutMs() + "ms",
                    true,
                    true
            );
        }
        CancellationReason reason = control.cancellationReason()
                .orElse(CancellationReason.EXPLICIT_CANCELLATION);
        return HandlerOutcome.failure("Job execution cancelled (" + reason.name() + ")", true, false);
    }

    private void logTerminalOutcome(ClaimedJob claimedJob, FinalizationResult finalized) {
        if (finalized.fencedOut()) {
            jobLogService.warnBestEffort(
                    claimedJob.executionId(),
                    "Execution fenced out during finalization for job " + claimedJob.jobId(),
                    Map.of("outcome", finalized.outcome().name())
            );
            return;
        }
        if (finalized.outcome() == FinalizationOutcome.COMPLETED) {
            jobLogService.infoBestEffort(
                    claimedJob.executionId(),
                    "Execution completed for job " + claimedJob.jobId(),
                    Map.of("outcome", finalized.outcome().name())
            );
            return;
        }
        jobLogService.errorBestEffort(
                claimedJob.executionId(),
                "Execution finalized with outcome " + finalized.outcome().name() + " for job " + claimedJob.jobId(),
                Map.of("outcome", finalized.outcome().name())
        );
    }

    private static boolean isDeadlineExceeded(ExecutionControl control) {
        if (control.deadlineExceeded()) {
            return true;
        }
        return control.cancellationSnapshot()
                .map(CancellationInfo::reason)
                .filter(reason -> reason == CancellationReason.DEADLINE_EXCEEDED)
                .isPresent();
    }

    private static String formatSafeExceptionMessage(RuntimeException ex) {
        String msg = ex.getMessage();
        String combined = (msg == null || msg.isBlank())
                ? ex.getClass().getSimpleName()
                : ex.getClass().getSimpleName() + ": " + msg;
        String redacted = LogRedactor.redact(combined);
        log.warn("Handler execution failed with {}: {}", ex.getClass().getSimpleName(), redacted);
        return redacted;
    }

    private record HandlerOutcome(
            boolean success,
            Map<String, Object> resultSummary,
            String errorMessage,
            boolean retryable,
            boolean timedOut,
            boolean externalInterrupt
    ) {
        static HandlerOutcome success(Map<String, Object> resultSummary) {
            return new HandlerOutcome(true, resultSummary, null, false, false, false);
        }

        static HandlerOutcome failure(String errorMessage, boolean retryable, boolean timedOut) {
            return new HandlerOutcome(false, Map.of(), errorMessage, retryable, timedOut, false);
        }

        static HandlerOutcome failure(String errorMessage, boolean retryable, boolean timedOut, boolean externalInterrupt) {
            return new HandlerOutcome(false, Map.of(), errorMessage, retryable, timedOut, externalInterrupt);
        }

        static HandlerOutcome externalInterrupt(String errorMessage) {
            return new HandlerOutcome(false, Map.of(), errorMessage, true, false, true);
        }
    }
}
