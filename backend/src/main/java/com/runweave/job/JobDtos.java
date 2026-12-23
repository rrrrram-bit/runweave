package com.runweave.job;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.*;
import com.runweave.common.security.LogRedactor;
import jakarta.validation.constraints.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public final class JobDtos {

    private JobDtos() {}

    public record CreateJobRequest(
            @NotBlank @Size(max = 200) String name,
            @NotNull JobType jobType,
            JobPriority priority,
            ScheduleType scheduleType,
            Instant scheduledAt,
            @Min(0) @Max(20) Integer maxRetries,
            @Min(100) Long initialBackoffMs,
            @DecimalMin("1.0") @DecimalMax("10.0") Double backoffMultiplier,
            @Min(1000) @Max(3600000) Long timeoutMs,
            Map<String, Object> payload
    ) {}

    public record JobResponse(
            UUID id,
            UUID scheduleId,
            String name,
            JobType jobType,
            JobPriority priority,
            JobStatus status,
            ScheduleType scheduleType,
            Instant scheduledAt,
            Instant nextRunAt,
            int maxRetries,
            int retryCount,
            long timeoutMs,
            String idempotencyKey,
            Map<String, Object> payload,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static JobResponse from(Job job) {
            return from(job, job.getPayload());
        }

        /**
         * Resource owners retain full access to their payload configuration.
         * Cross-tenant administrative reads return a non-mutating, recursively redacted view of {@code payload}.
         */
        public static JobResponse from(Job job, AuthenticatedUser viewer) {
            boolean isOwner = viewer != null && viewer.id().equals(job.getCreatedBy());
            Map<String, Object> visiblePayload = isOwner
                    ? job.getPayload()
                    : LogRedactor.redactMetadata(job.getPayload());
            return from(job, visiblePayload);
        }

        private static JobResponse from(Job job, Map<String, Object> payload) {
            return new JobResponse(
                    job.getId(),
                    job.getScheduleId(),
                    job.getName(),
                    job.getJobType(),
                    job.getPriority(),
                    job.getStatus(),
                    job.getScheduleType(),
                    job.getScheduledAt(),
                    job.getNextRunAt(),
                    job.getMaxRetries(),
                    job.getRetryCount(),
                    job.getTimeoutMs(),
                    job.getIdempotencyKey(),
                    payload,
                    job.getCreatedAt(),
                    job.getUpdatedAt()
            );
        }
    }

    public record AdminJobResponse(
            UUID id,
            UUID createdBy,
            UUID scheduleId,
            String name,
            JobType jobType,
            JobPriority priority,
            JobStatus status,
            ScheduleType scheduleType,
            int maxRetries,
            int retryCount,
            UUID activeExecutionId,
            String leaseOwner,
            long leaseEpoch,
            Instant leaseExpiresAt,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static AdminJobResponse from(Job job) {
            return new AdminJobResponse(
                    job.getId(),
                    job.getCreatedBy(),
                    job.getScheduleId(),
                    job.getName(),
                    job.getJobType(),
                    job.getPriority(),
                    job.getStatus(),
                    job.getScheduleType(),
                    job.getMaxRetries(),
                    job.getRetryCount(),
                    job.getActiveExecutionId(),
                    job.getLeaseOwner(),
                    job.getLeaseEpoch(),
                    job.getLeaseExpiresAt(),
                    job.getCreatedAt(),
                    job.getUpdatedAt()
            );
        }
    }

    public record JobExecutionResponse(
            UUID id,
            UUID jobId,
            String workerId,
            int attemptNumber,
            ExecutionStatus status,
            Instant startedAt,
            Instant finishedAt,
            Long durationMs,
            String errorMessage,
            Map<String, Object> resultSummary
    ) {
        public static JobExecutionResponse from(JobExecution ex) {
            return from(ex, ex.getErrorMessage(), ex.getResultSummary());
        }

        /**
         * Execution owners retain full visibility of {@code resultSummary} and {@code errorMessage}.
         * Cross-tenant administrative reads return recursively redacted metadata without mutating stored rows.
         */
        public static JobExecutionResponse from(JobExecution ex, Job job, AuthenticatedUser viewer) {
            boolean isOwner = viewer != null && job != null && viewer.id().equals(job.getCreatedBy());
            String visibleError = (isOwner || ex.getErrorMessage() == null)
                    ? ex.getErrorMessage()
                    : LogRedactor.redact(ex.getErrorMessage());
            Map<String, Object> visibleSummary = isOwner
                    ? ex.getResultSummary()
                    : LogRedactor.redactMetadata(ex.getResultSummary());
            return from(ex, visibleError, visibleSummary);
        }

        private static JobExecutionResponse from(
                JobExecution ex,
                String errorMessage,
                Map<String, Object> resultSummary
        ) {
            return new JobExecutionResponse(
                    ex.getId(),
                    ex.getJobId(),
                    ex.getWorkerId(),
                    ex.getAttemptNumber(),
                    ex.getStatus(),
                    ex.getStartedAt(),
                    ex.getFinishedAt(),
                    ex.getDurationMs(),
                    errorMessage,
                    resultSummary
            );
        }
    }

    public record JobExecutionsPage(
            List<JobExecutionResponse> executions,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean hasNext
    ) {}

    public record JobLogEntry(
            Long id,
            LogLevel level,
            String message,
            Map<String, Object> metadata,
            Instant loggedAt
    ) {
        public static JobLogEntry from(JobLog log) {
            return new JobLogEntry(log.getId(), log.getLevel(), log.getMessage(), log.getMetadata(), log.getLoggedAt());
        }

        public static JobLogEntry from(JobLog log, Job job, AuthenticatedUser viewer) {
            boolean isOwner = viewer != null && job != null && viewer.id().equals(job.getCreatedBy());
            if (isOwner) {
                return from(log);
            }
            return new JobLogEntry(
                    log.getId(),
                    log.getLevel(),
                    LogRedactor.redact(log.getMessage()),
                    LogRedactor.redactMetadata(log.getMetadata()),
                    log.getLoggedAt()
            );
        }
    }

    public record JobLogsPage(
            UUID executionId,
            List<JobLogEntry> logs,
            Long nextCursor
    ) {}
}
