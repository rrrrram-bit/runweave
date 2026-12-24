package com.runweave.outbox;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.redis.RedisKeys;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Objects;

/**
 * Best-effort Redis Pub/Sub publisher that wakes idle workers when jobs become {@code QUEUED}.
 *
 * <p>PostgreSQL remains the sole source of truth: wake-ups are sent only after successful
 * transaction commits (coalesced to one notification per transaction), and Redis errors are
 * swallowed so committed PostgreSQL work never rolls back.</p>
 */
@Component
public class WorkerWakeupPublisher {

    public static final String SOURCE_AFTER_COMMIT = "AFTER_COMMIT";
    public static final String SOURCE_OUTBOX_DISPATCHER = "OUTBOX_DISPATCHER";
    public static final String SOURCE_DIRECT = "DIRECT";

    private static final Logger log = LoggerFactory.getLogger(WorkerWakeupPublisher.class);
    private static final Object TX_COALESCE_KEY = new Object();

    private final StringRedisTemplate redisTemplate;
    private final RunWeaveProperties properties;
    private final MeterRegistry meterRegistry;
    private final Counter afterCommitSentCounter;
    private final Counter afterCommitFailedCounter;
    private final Counter outboxSentCounter;
    private final Counter outboxFailedCounter;
    private final Counter directSentCounter;
    private final Counter directFailedCounter;

    @Autowired
    public WorkerWakeupPublisher(StringRedisTemplate redisTemplate,
                                 RunWeaveProperties properties,
                                 MeterRegistry meterRegistry) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.afterCommitSentCounter = registerCounter(SOURCE_AFTER_COMMIT, "sent");
        this.afterCommitFailedCounter = registerCounter(SOURCE_AFTER_COMMIT, "failed");
        this.outboxSentCounter = registerCounter(SOURCE_OUTBOX_DISPATCHER, "sent");
        this.outboxFailedCounter = registerCounter(SOURCE_OUTBOX_DISPATCHER, "failed");
        this.directSentCounter = registerCounter(SOURCE_DIRECT, "sent");
        this.directFailedCounter = registerCounter(SOURCE_DIRECT, "failed");
    }

    public WorkerWakeupPublisher(StringRedisTemplate redisTemplate, RunWeaveProperties properties) {
        this(redisTemplate, properties, new SimpleMeterRegistry());
    }

    private Counter registerCounter(String source, String outcome) {
        return Counter.builder("runweave.worker.wakeup.published")
                .description("Best-effort worker wake-up notifications published via Redis Pub/Sub")
                .tag("source", source)
                .tag("outcome", outcome)
                .register(meterRegistry);
    }

    /**
     * Schedules a single coalesced wake-up notification to fire after the active PostgreSQL
     * transaction commits, or publishes immediately if no transaction synchronization is active.
     */
    public void publishWakeupAfterCommit() {
        if (!isWakeupEnabled()) {
            return;
        }
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            if (TransactionSynchronizationManager.hasResource(TX_COALESCE_KEY)) {
                return;
            }
            TransactionSynchronizationManager.bindResource(TX_COALESCE_KEY, Boolean.TRUE);
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    publishWakeupQuietly(SOURCE_AFTER_COMMIT);
                }

                @Override
                public void afterCompletion(int status) {
                    TransactionSynchronizationManager.unbindResourceIfPossible(TX_COALESCE_KEY);
                }
            });
            return;
        }
        publishWakeupQuietly(SOURCE_DIRECT);
    }

    /**
     * Publishes a best-effort wake-up notification without propagating Redis failures.
     */
    public boolean publishWakeupQuietly(String source) {
        if (!isWakeupEnabled()) {
            return false;
        }
        try {
            redisTemplate.convertAndSend(RedisKeys.WORKER_WAKEUP_CHANNEL, source);
            sentCounter(source).increment();
            return true;
        } catch (Exception ex) {
            failedCounter(source).increment();
            log.warn("Best-effort worker wake-up publish failed (source={}, fallback polling unaffected): {}",
                    source, ex.getMessage());
            return false;
        }
    }

    private boolean isWakeupEnabled() {
        return properties.worker() == null || properties.worker().wakeupEnabled();
    }

    private Counter sentCounter(String source) {
        return switch (source) {
            case SOURCE_AFTER_COMMIT -> afterCommitSentCounter;
            case SOURCE_OUTBOX_DISPATCHER -> outboxSentCounter;
            case SOURCE_DIRECT -> directSentCounter;
            default -> Counter.builder("runweave.worker.wakeup.published")
                    .tag("source", source)
                    .tag("outcome", "sent")
                    .register(meterRegistry);
        };
    }

    private Counter failedCounter(String source) {
        return switch (source) {
            case SOURCE_AFTER_COMMIT -> afterCommitFailedCounter;
            case SOURCE_OUTBOX_DISPATCHER -> outboxFailedCounter;
            case SOURCE_DIRECT -> directFailedCounter;
            default -> Counter.builder("runweave.worker.wakeup.published")
                    .tag("source", source)
                    .tag("outcome", "failed")
                    .register(meterRegistry);
        };
    }
}
