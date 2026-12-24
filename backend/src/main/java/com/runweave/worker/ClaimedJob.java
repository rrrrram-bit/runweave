package com.runweave.worker;

import com.runweave.common.domain.JobType;
import com.runweave.worker.handler.JobPayloadSupport;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable snapshot of an atomically claimed job and its newly created {@code RUNNING} execution.
 */
public record ClaimedJob(
        UUID jobId,
        UUID executionId,
        String workerId,
        JobType jobType,
        Map<String, Object> payload,
        int attemptNumber,
        long leaseEpoch,
        UUID leaseToken,
        Instant leaseExpiresAt,
        long timeoutMs,
        String idempotencyKey,
        Long claimStartedNanos
) {

    public ClaimedJob(
            UUID jobId,
            UUID executionId,
            String workerId,
            JobType jobType,
            Map<String, Object> payload,
            int attemptNumber,
            long leaseEpoch,
            UUID leaseToken,
            Instant leaseExpiresAt,
            long timeoutMs
    ) {
        this(jobId, executionId, workerId, jobType, payload, attemptNumber, leaseEpoch, leaseToken, leaseExpiresAt, timeoutMs, null, null);
    }

    public ClaimedJob(
            UUID jobId,
            UUID executionId,
            String workerId,
            JobType jobType,
            Map<String, Object> payload,
            int attemptNumber,
            long leaseEpoch,
            UUID leaseToken,
            Instant leaseExpiresAt,
            long timeoutMs,
            String idempotencyKey
    ) {
        this(jobId, executionId, workerId, jobType, payload, attemptNumber, leaseEpoch, leaseToken, leaseExpiresAt, timeoutMs, idempotencyKey, null);
    }

    public ClaimedJob {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(executionId, "executionId must not be null");
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }
        Objects.requireNonNull(jobType, "jobType must not be null");
        payload = JobPayloadSupport.deepFreezeMap(payload, "payload");
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1");
        }
        if (leaseEpoch < 1) {
            throw new IllegalArgumentException("leaseEpoch must be >= 1");
        }
        Objects.requireNonNull(leaseToken, "leaseToken must not be null");
        Objects.requireNonNull(leaseExpiresAt, "leaseExpiresAt must not be null");
        if (timeoutMs < 1) {
            throw new IllegalArgumentException("timeoutMs must be >= 1");
        }
    }
}
