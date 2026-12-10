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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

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
        FinalizationResult finalized = outcome.success()
                ? finalizer.finalizeSuccess(claimedJob, outcome.resultSummary())
                : finalizer.finalizeFailure(claimedJob, outcome.errorMessage(), outcome.retryable(), outcome.timedOut());
        logTerminalOutcome(claimedJob, finalized);
        return finalized;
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
                executionControl
        );

        try {
            JobExecutionResult result = handler.execute(context);
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            if (result == null) {
                return HandlerOutcome.failure("Job handler returned null result", true, false);
            }
            if (result.success()) {
                return HandlerOutcome.success(result.resultSummary());
            }
            return HandlerOutcome.failure(result.errorMessage(), result.retryable(), false);
        } catch (InvalidJobPayloadException ex) {
            return HandlerOutcome.failure(ex.getMessage(), false, false);
        } catch (InterruptedException ex) {
            boolean deadlineExceeded = isDeadlineExceeded(executionControl);
            if (!deadlineExceeded) {
                Thread.currentThread().interrupt();
            }
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            return HandlerOutcome.failure("Job execution interrupted", true, false);
        } catch (RuntimeException ex) {
            if (isCancelledOrExpired(executionControl)) {
                return cancelledOutcome(claimedJob, executionControl);
            }
            return HandlerOutcome.failure(formatSafeExceptionMessage(ex), true, false);
        }
    }

    private static boolean isCancelledOrExpired(ExecutionControl control) {
        control.isExpired();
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
            boolean timedOut
    ) {
        static HandlerOutcome success(Map<String, Object> resultSummary) {
            return new HandlerOutcome(true, resultSummary, null, false, false);
        }

        static HandlerOutcome failure(String errorMessage, boolean retryable, boolean timedOut) {
            return new HandlerOutcome(false, Map.of(), errorMessage, retryable, timedOut);
        }
    }
}
