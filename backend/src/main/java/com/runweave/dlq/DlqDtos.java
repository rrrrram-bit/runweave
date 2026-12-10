package com.runweave.dlq;

import com.runweave.common.domain.JobStatus;
import com.runweave.common.security.LogRedactor;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public final class DlqDtos {

    private static final Set<String> ALLOWED_SNAPSHOT_KEYS = Set.of(
            "jobId",
            "name",
            "jobType",
            "priority",
            "scheduleType",
            "maxRetries",
            "retryCount",
            "timeoutMs",
            "payload"
    );

    private DlqDtos() {
    }

    public record DlqPage(
            List<DlqEntryResponse> entries,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean hasNext
    ) {
    }

    public record DlqEntryResponse(
            UUID id,
            UUID jobId,
            UUID lastExecutionId,
            Map<String, Object> jobSnapshot,
            String failureReason,
            int totalAttempts,
            Instant failedAt,
            Instant reprocessedAt,
            UUID reprocessedBy
    ) {
        public static DlqEntryResponse from(DeadLetterJob entity) {
            return new DlqEntryResponse(
                    entity.getId(),
                    entity.getJobId(),
                    entity.getLastExecutionId(),
                    sanitizeSnapshot(entity.getJobSnapshot()),
                    LogRedactor.redact(entity.getFailureReason()),
                    entity.getTotalAttempts(),
                    entity.getFailedAt(),
                    entity.getReprocessedAt(),
                    entity.getReprocessedBy()
            );
        }
    }

    public record DlqReplayResponse(
            UUID dlqId,
            UUID jobId,
            JobStatus status,
            Instant reprocessedAt,
            UUID reprocessedBy
    ) {
    }

    private static Map<String, Object> sanitizeSnapshot(Map<String, Object> rawSnapshot) {
        if (rawSnapshot == null || rawSnapshot.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> sanitized = new LinkedHashMap<>();
        for (String key : ALLOWED_SNAPSHOT_KEYS) {
            if (!rawSnapshot.containsKey(key)) {
                continue;
            }
            Object value = rawSnapshot.get(key);
            if ("payload".equals(key)) {
                sanitized.put(key, sanitizePayloadValue(value));
            } else if ("name".equals(key) && value instanceof String text) {
                sanitized.put(key, LogRedactor.redact(text));
            } else {
                sanitized.put(key, value);
            }
        }
        return Collections.unmodifiableMap(sanitized);
    }

    private static Object sanitizePayloadValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> stringKeyMap = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() != null) {
                    stringKeyMap.put(String.valueOf(entry.getKey()), entry.getValue());
                }
            }
            return LogRedactor.redactMetadata(stringKeyMap);
        }
        if (value instanceof String text) {
            return LogRedactor.redact(text);
        }
        return value;
    }
}
