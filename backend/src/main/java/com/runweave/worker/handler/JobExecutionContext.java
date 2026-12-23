package com.runweave.worker.handler;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Deeply immutable execution context passed to {@link JobHandler#execute(JobExecutionContext)}.
 */
public record JobExecutionContext(
        UUID jobId,
        UUID executionId,
        int attemptNumber,
        Map<String, Object> payload,
        ExecutionControl executionControl,
        long leaseEpoch,
        String idempotencyKey
) {

    public JobExecutionContext(
            UUID jobId,
            UUID executionId,
            int attemptNumber,
            Map<String, Object> payload
    ) {
        this(jobId, executionId, attemptNumber, payload, ExecutionControl.unbounded(), 1L, null);
    }

    public JobExecutionContext(
            UUID jobId,
            UUID executionId,
            int attemptNumber,
            Map<String, Object> payload,
            ExecutionControl executionControl
    ) {
        this(jobId, executionId, attemptNumber, payload, executionControl, 1L, null);
    }

    public JobExecutionContext {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(executionId, "executionId must not be null");
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1");
        }
        payload = JobPayloadSupport.deepFreezeMap(payload, "payload");
        Objects.requireNonNull(executionControl, "executionControl must not be null");
        if (leaseEpoch < 1L) {
            throw new IllegalArgumentException("leaseEpoch must be >= 1");
        }
    }

    /**
     * Returns the stable job-level idempotency key used for downstream webhook deduplication.
     */
    public String effectiveIdempotencyKey() {
        return (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey
                : "job:" + jobId;
    }
}

