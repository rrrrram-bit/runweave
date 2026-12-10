package com.runweave.outbox;

import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.security.LogRedactor;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public final class OutboxAdminDtos {

    private OutboxAdminDtos() {
    }

    public record OutboxPage(
            List<OutboxEventResponse> events,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean hasNext
    ) {
    }

    public record OutboxEventResponse(
            UUID id,
            String aggregateType,
            UUID aggregateId,
            String eventType,
            Map<String, Object> payload,
            OutboxStatus status,
            int retryCount,
            int maxRetries,
            Instant nextAttemptAt,
            String lastError,
            String lockedBy,
            Instant lockedUntil,
            Instant createdAt,
            Instant publishedAt
    ) {
        public static OutboxEventResponse from(OutboxEvent entity) {
            return new OutboxEventResponse(
                    entity.getId(),
                    entity.getAggregateType(),
                    entity.getAggregateId(),
                    entity.getEventType(),
                    LogRedactor.redactMetadata(entity.getPayload()),
                    entity.getStatus(),
                    entity.getRetryCount(),
                    entity.getMaxRetries(),
                    entity.getNextAttemptAt(),
                    LogRedactor.redact(entity.getLastError()),
                    entity.getLockedBy(),
                    entity.getLockedUntil(),
                    entity.getCreatedAt(),
                    entity.getPublishedAt()
            );
        }
    }

    public record OutboxRetryResponse(
            UUID id,
            OutboxStatus status,
            int retryCount,
            Instant nextAttemptAt
    ) {
    }
}
