package com.runweave.job;

import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.MisfirePolicy;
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
                    s.getPayload(),
                    s.getCreatedAt(),
                    s.getUpdatedAt()
            );
        }
    }
}
