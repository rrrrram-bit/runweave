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
        ExecutionControl executionControl
) {

    public JobExecutionContext(
            UUID jobId,
            UUID executionId,
            int attemptNumber,
            Map<String, Object> payload
    ) {
        this(jobId, executionId, attemptNumber, payload, ExecutionControl.unbounded());
    }

    public JobExecutionContext {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(executionId, "executionId must not be null");
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1");
        }
        payload = JobPayloadSupport.deepFreezeMap(payload, "payload");
        Objects.requireNonNull(executionControl, "executionControl must not be null");
    }
}

