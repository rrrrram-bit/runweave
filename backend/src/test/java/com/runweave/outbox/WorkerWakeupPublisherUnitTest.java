package com.runweave.outbox;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.redis.RedisKeys;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class WorkerWakeupPublisherUnitTest {

    private StringRedisTemplate redisTemplate;
    private SimpleMeterRegistry meterRegistry;
    private WorkerWakeupPublisher publisher;
    private OutboxEventRepository outboxEventRepository;
    private OutboxPublisher outboxPublisher;

    @BeforeEach
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        meterRegistry = new SimpleMeterRegistry();
        publisher = new WorkerWakeupPublisher(redisTemplate, defaultProps(true), meterRegistry);
        outboxEventRepository = mock(OutboxEventRepository.class);
        outboxPublisher = new OutboxPublisher(outboxEventRepository, publisher);
    }

    @AfterEach
    void clearSync() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void coalescesMultipleReadyEnqueuesInOneTransactionAndPublishesOnlyAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();

        for (int i = 0; i < 5; i++) {
            outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.HIGH, "JOB_ENQUEUE_READY");
        }

        // Delayed events must not trigger immediate worker wake-ups
        outboxPublisher.enqueueDelayed(UUID.randomUUID(), JobPriority.NORMAL, java.time.Instant.now().plusSeconds(60));

        // Nothing published before commit
        verify(redisTemplate, never()).convertAndSend(anyString(), anyString());

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
            sync.afterCompletion(TransactionSynchronization.STATUS_COMMITTED);
        }

        verify(redisTemplate, times(1))
                .convertAndSend(RedisKeys.WORKER_WAKEUP_CHANNEL, WorkerWakeupPublisher.SOURCE_AFTER_COMMIT);
        assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                .tag("outcome", "sent")
                .counter()
                .count()).isEqualTo(1.0);
    }

    @Test
    void rolledBackTransactionNeverPublishesWakeupAndCleansSynchronizationResource() {
        TransactionSynchronizationManager.initSynchronization();
        outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.CRITICAL, "JOB_ENQUEUE_READY");

        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
        }

        verify(redisTemplate, never()).convertAndSend(anyString(), anyString());
        assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                .tag("outcome", "sent")
                .counter()
                .count()).isZero();
    }

    @Test
    void redisFailureAfterCommitIsSwallowedAndRecordedWithoutThrowing() {
        doThrow(new RedisConnectionFailureException("Redis unavailable"))
                .when(redisTemplate).convertAndSend(anyString(), anyString());

        TransactionSynchronizationManager.initSynchronization();
        outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.NORMAL, "JOB_ENQUEUE_READY");

        assertThatCode(() -> {
            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
                sync.afterCompletion(TransactionSynchronization.STATUS_COMMITTED);
            }
        }).doesNotThrowAnyException();

        assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                .tag("outcome", "failed")
                .counter()
                .count()).isEqualTo(1.0);
    }

    @Test
    void disabledWakeupSkipsPublishing() {
        WorkerWakeupPublisher disabled = new WorkerWakeupPublisher(
                redisTemplate, defaultProps(false), meterRegistry);
        disabled.publishWakeupAfterCommit();
        assertThat(disabled.publishWakeupQuietly(WorkerWakeupPublisher.SOURCE_OUTBOX_DISPATCHER)).isFalse();

        verify(redisTemplate, never()).convertAndSend(anyString(), anyString());
    }

    private static RunWeaveProperties defaultProps(boolean wakeupEnabled) {
        return new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(10, 250, 10_000, 30, 15_000, 60_000, 30_000, 5_000, wakeupEnabled),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 50),
                new RunWeaveProperties.RetryProperties(300_000),
                new RunWeaveProperties.RateLimitProperties(false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60))
        );
    }
}
