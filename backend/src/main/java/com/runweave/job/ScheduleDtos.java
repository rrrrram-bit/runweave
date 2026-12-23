package com.runweave.job;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.MisfirePolicy;
import com.runweave.common.security.LogRedactor;
import jakarta.validation.constraints.*;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public final class ScheduleDtos {

    private ScheduleDtos() {}

    public record CreateScheduleRequest(
            @NotBlank @Size(max = 200) String name,
            @NotNull JobType jobType,
            JobPriority priority,
            @NotBlank @Size(max = 100) String cronExpression,
            @Size(max = 64) String timezone,
            MisfirePolicy misfirePolicy,
            @Min(0) @Max(20) Integer maxRetries,
            @Min(100) Long initialBackoffMs,
            @DecimalMin("1.0") @DecimalMax("10.0") Double backoffMultiplier,
            @Min(1000) @Max(3600000) Long timeoutMs,
            Map<String, Object> payload
    ) {}

    public record ScheduleResponse(
            UUID id,
            String name,
            JobType jobType,
            JobPriority priority,
            String cronExpression,
            String timezone,
            MisfirePolicy misfirePolicy,
            int maxRetries,
            long timeoutMs,
            boolean isActive,
            Instant lastRunAt,
            Instant nextRunAt,
            Map<String, Object> payload,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static ScheduleResponse from(JobSchedule s) {
            return from(s, s.getPayload());
        }

        /**
         * Resource owners retain full access to their payload configuration.
         * Cross-tenant administrative reads return a non-mutating, recursively redacted view of {@code payload}.
         */
        public static ScheduleResponse from(JobSchedule s, AuthenticatedUser viewer) {
            boolean isOwner = viewer != null && viewer.id().equals(s.getCreatedBy());
            Map<String, Object> visiblePayload = isOwner
                    ? s.getPayload()
                    : LogRedactor.redactMetadata(s.getPayload());
            return from(s, visiblePayload);
        }

        private static ScheduleResponse from(JobSchedule s, Map<String, Object> payload) {
            return new ScheduleResponse(
                    s.getId(),
                    s.getName(),
                    s.getJobType(),
                    s.getPriority(),
                    s.getCronExpression(),
                    s.getTimezone(),
                    s.getMisfirePolicy(),
                    s.getMaxRetries(),
                    s.getTimeoutMs(),
                    s.isActive(),
                    s.getLastRunAt(),
                    s.getNextRunAt(),
                    payload,
                    s.getCreatedAt(),
                    s.getUpdatedAt()
            );
        }
    }
}
