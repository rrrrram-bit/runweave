package com.runweave.job;

import com.runweave.common.domain.*;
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
                    job.getPayload(),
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
            return new JobExecutionResponse(
                    ex.getId(),
                    ex.getJobId(),
                    ex.getWorkerId(),
                    ex.getAttemptNumber(),
                    ex.getStatus(),
                    ex.getStartedAt(),
                    ex.getFinishedAt(),
                    ex.getDurationMs(),
                    ex.getErrorMessage(),
                    ex.getResultSummary()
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
    }

    public record JobLogsPage(
            UUID executionId,
            List<JobLogEntry> logs,
            Long nextCursor
    ) {}
}
