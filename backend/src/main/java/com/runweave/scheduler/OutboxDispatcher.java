package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.security.LogRedactor;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.WorkerWakeupPublisher;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

@Component
@Profile({"scheduler", "all"})
public class OutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);
    private static final long BASE_RETRY_BACKOFF_MS = 1_000L;

    private final OutboxEventRepository outboxEventRepository;
    private final WorkerWakeupPublisher workerWakeupPublisher;
    private final RunWeaveProperties properties;
    private final String dispatcherId;
    private final Counter dispatchFailureCounter;
    private final AtomicReference<Instant> lastSuccessfulPollAt = new AtomicReference<>();

    @Autowired
    public OutboxDispatcher(OutboxEventRepository outboxEventRepository,
                            WorkerWakeupPublisher workerWakeupPublisher,
                            RunWeaveProperties properties,
                            MeterRegistry meterRegistry) {
        this(outboxEventRepository, workerWakeupPublisher, properties, generateDispatcherId(), meterRegistry);
    }

    public OutboxDispatcher(OutboxEventRepository outboxEventRepository,
                            WorkerWakeupPublisher workerWakeupPublisher,
                            RunWeaveProperties properties) {
        this(outboxEventRepository, workerWakeupPublisher, properties, generateDispatcherId(), new SimpleMeterRegistry());
    }

    OutboxDispatcher(OutboxEventRepository outboxEventRepository,
                     WorkerWakeupPublisher workerWakeupPublisher,
                     RunWeaveProperties properties,
                     String dispatcherId) {
        this(outboxEventRepository, workerWakeupPublisher, properties, dispatcherId, new SimpleMeterRegistry());
    }

    OutboxDispatcher(OutboxEventRepository outboxEventRepository,
                     WorkerWakeupPublisher workerWakeupPublisher,
                     RunWeaveProperties properties,
                     String dispatcherId,
                     MeterRegistry meterRegistry) {
        this.outboxEventRepository = Objects.requireNonNull(
                outboxEventRepository, "outboxEventRepository must not be null");
        this.workerWakeupPublisher = Objects.requireNonNull(
                workerWakeupPublisher, "workerWakeupPublisher must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.dispatcherId = Objects.requireNonNull(dispatcherId, "dispatcherId must not be null");
        Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.dispatchFailureCounter = Counter.builder("runweave.outbox.dispatch.failures")
                .description("Number of failed outbox event dispatch attempts recorded by the dispatcher")
                .register(meterRegistry);
    }

    public String getDispatcherId() {
        return dispatcherId;
    }

    /**
     * Returns the completion timestamp of the most recent dispatcher poll cycle that finished without
     * throwing. Completion indicates the poll cycle ran to the end (even if individual events were
     * scheduled for retry), not that every event in the batch was published successfully.
     */
    public Instant getLastSuccessfulPollAt() {
        return lastSuccessfulPollAt.get();
    }

    /**
     * Two-phase outbox dispatch:
     * TX1 (claimBatch) commits before Redis wake-up I/O, each event claim is renewed before dispatch,
     * and TX2 (markPublished / markFailedAttempt) finalizes. Backup wake-up signals are coalesced per batch.
     */
    @Scheduled(fixedDelayString = "${runweave.scheduler.outbox-poll-interval-ms:250}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public void dispatchPendingEvents() {
        int lockSeconds = properties.scheduler().effectiveOutboxClaimLockSeconds();
        int batchSize = properties.scheduler().effectiveOutboxBatchSize();
        List<OutboxEvent> claimed = outboxEventRepository.claimBatch(dispatcherId, lockSeconds, batchSize);
        boolean readyWakeupAttemptedInBatch = false;
        for (OutboxEvent event : claimed) {
            readyWakeupAttemptedInBatch = processClaimedEventInternal(event, !readyWakeupAttemptedInBatch)
                    || readyWakeupAttemptedInBatch;
        }
        lastSuccessfulPollAt.set(Instant.now());
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.reaper-interval-ms:15000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public void recoverExpiredProcessingClaims() {
        int recovered = outboxEventRepository.recoverExpiredProcessing();
        if (recovered > 0) {
            log.warn("Recovered {} expired PROCESSING outbox event(s)", recovered);
        }
    }

    void processClaimedEvent(OutboxEvent event) {
        processClaimedEventInternal(event, true);
    }

    private boolean processClaimedEventInternal(OutboxEvent event, boolean emitReadyWakeup) {
        int lockSeconds = properties.scheduler().effectiveOutboxClaimLockSeconds();
        int renewed = outboxEventRepository.renewClaim(
                event.getId(), dispatcherId, event.getClaimToken(), lockSeconds);
        if (renewed == 0) {
            log.warn("Outbox event {} claim renewal failed (expired or reassigned); skipping publish (dispatcher={})",
                    event.getId(), dispatcherId);
            return false;
        }

        try {
            boolean attemptedWakeup = dispatchOutboxEvent(event, emitReadyWakeup);
            int updated = outboxEventRepository.markPublished(event.getId(), dispatcherId, event.getClaimToken());
            if (updated == 0) {
                log.warn("Outbox event {} finalization skipped; claim token expired or reassigned (dispatcher={})",
                        event.getId(), dispatcherId);
            } else {
                log.debug("Published outbox event {} (type={}, aggregateId={})",
                        event.getId(), event.getEventType(), event.getAggregateId());
            }
            return attemptedWakeup;
        } catch (Exception ex) {
            long backoffMs = computeBackoffMs(event.getRetryCount());
            String errorSummary = sanitizeError(ex);
            int updated = outboxEventRepository.markFailedAttempt(
                    event.getId(), dispatcherId, event.getClaimToken(), backoffMs, errorSummary);

            if (updated == 0) {
                log.warn("Outbox event {} failure update skipped; claim token no longer active (dispatcher={})",
                        event.getId(), dispatcherId);
            } else {
                dispatchFailureCounter.increment();
                if (event.getRetryCount() + 1 >= event.getMaxRetries()) {
                    log.error("Outbox event {} permanently FAILED after {} attempts (type={}): {}",
                            event.getId(), event.getMaxRetries(), event.getEventType(), errorSummary);
                } else {
                    log.warn("Outbox event {} publish failed (attempt {}/{}), retry in {} ms: {}",
                            event.getId(), event.getRetryCount() + 1, event.getMaxRetries(), backoffMs, errorSummary);
                }
            }
            return false;
        }
    }

    private boolean dispatchOutboxEvent(OutboxEvent event, boolean emitReadyWakeup) {
        Map<String, Object> payload = event.getPayload();
        if (payload == null) {
            throw new IllegalArgumentException("Outbox event payload must not be null");
        }

        String eventType = event.getEventType();
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("Outbox eventType must not be blank");
        }

        parseUuid(payload.get("jobId"), "jobId");

        switch (eventType) {
            case "JOB_ENQUEUE_READY", "JOB_REPLAY_ENQUEUE" -> {
                parsePriority(payload.get("priority"));
                if (emitReadyWakeup) {
                    workerWakeupPublisher.publishWakeupQuietly(
                            WorkerWakeupPublisher.SOURCE_OUTBOX_DISPATCHER);
                    return true;
                }
                return false;
            }
            case "JOB_ENQUEUE_DELAYED" -> {
                parseEpochMs(payload.get("nextRunAtEpochMs"));
                // Delayed jobs are promoted directly from PostgreSQL; no Redis delayed ZSET write needed.
                return false;
            }
            default -> throw new IllegalArgumentException("Unsupported outbox event type: " + eventType);
        }
    }

    long computeBackoffMs(int retryCount) {
        long shift = Math.min(Math.max(retryCount, 0), 20);
        long exponential = BASE_RETRY_BACKOFF_MS * (1L << shift);
        long maxDelay = properties.retry() != null && properties.retry().maxDelayMs() > 0
                ? properties.retry().maxDelayMs()
                : 300_000L;
        return Math.min(maxDelay, exponential);
    }

    private static UUID parseUuid(Object value, String fieldName) {
        if (value == null) {
            throw new IllegalArgumentException("Missing required field: " + fieldName);
        }
        try {
            return UUID.fromString(value.toString().trim());
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Invalid UUID for field: " + fieldName);
        }
    }

    private static JobPriority parsePriority(Object value) {
        if (value == null) {
            throw new IllegalArgumentException("Missing required field: priority");
        }
        try {
            return JobPriority.valueOf(value.toString().trim());
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Invalid priority value");
        }
    }

    private static long parseEpochMs(Object value) {
        if (value instanceof Number num) {
            return num.longValue();
        }
        if (value != null) {
            try {
                return Long.parseLong(value.toString().trim());
            } catch (NumberFormatException ignored) {
                // handled below
            }
        }
        throw new IllegalArgumentException("Missing or invalid nextRunAtEpochMs");
    }

    private static String sanitizeError(Exception ex) {
        String msg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
        String redacted = LogRedactor.redact(msg);
        return redacted.length() > 500 ? redacted.substring(0, 500) : redacted;
    }

    private static String generateDispatcherId() {
        String host = "node";
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception ignored) {
            // fallback to default host label
        }
        return host + "-outbox-" + UUID.randomUUID();
    }
}
