package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.worker.WorkerRepository;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;

/**
 * Operational Actuator health indicator for standalone {@code scheduler} processes.
 *
 * <p>Verifies that the {@link ThreadPoolTaskScheduler} executor is running, PostgreSQL queries
 * succeed, and {@link OutboxDispatcher} scheduling ticks are not stalled.</p>
 */
@Component("scheduler")
@Profile("scheduler")
public class SchedulerHealthIndicator implements HealthIndicator {

    private static final long MIN_STALE_POLL_THRESHOLD_MS = 30_000L;

    private final OutboxDispatcher outboxDispatcher;
    private final ObjectProvider<ThreadPoolTaskScheduler> taskSchedulerProvider;
    private final WorkerRepository workerRepository;
    private final RunWeaveProperties properties;
    private final long initialDelayMs;
    private final Supplier<Instant> clock;
    private final Instant startedAt;

    @Autowired
    public SchedulerHealthIndicator(OutboxDispatcher outboxDispatcher,
                                    ObjectProvider<ThreadPoolTaskScheduler> taskSchedulerProvider,
                                    WorkerRepository workerRepository,
                                    RunWeaveProperties properties,
                                    @Value("${runweave.scheduler.initial-delay-ms:0}") long initialDelayMs) {
        this(outboxDispatcher, taskSchedulerProvider, workerRepository, properties, initialDelayMs, Instant::now);
    }

    SchedulerHealthIndicator(OutboxDispatcher outboxDispatcher,
                             ObjectProvider<ThreadPoolTaskScheduler> taskSchedulerProvider,
                             WorkerRepository workerRepository,
                             RunWeaveProperties properties,
                             long initialDelayMs,
                             Supplier<Instant> clock) {
        this.outboxDispatcher = Objects.requireNonNull(outboxDispatcher, "outboxDispatcher must not be null");
        this.taskSchedulerProvider = Objects.requireNonNull(
                taskSchedulerProvider, "taskSchedulerProvider must not be null");
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.initialDelayMs = Math.max(0L, initialDelayMs);
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.startedAt = this.clock.get();
    }

    @Override
    public Health health() {
        ThreadPoolTaskScheduler taskScheduler = taskSchedulerProvider.getIfAvailable();
        if (taskScheduler == null) {
            return Health.down()
                    .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                    .withDetail("reason", "TaskScheduler bean is missing")
                    .build();
        }

        ScheduledExecutorService executor = taskScheduler.getScheduledExecutor();
        if (executor.isShutdown() || executor.isTerminated()) {
            return Health.down()
                    .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                    .withDetail("schedulerActive", false)
                    .withDetail("reason", "TaskScheduler executor is shut down")
                    .build();
        }

        Instant dbNow;
        try {
            dbNow = workerRepository.currentDatabaseTimestamp();
            if (dbNow == null) {
                return Health.down()
                        .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                        .withDetail("reason", "PostgreSQL timestamp query returned null")
                        .build();
            }
        } catch (RuntimeException ex) {
            return Health.down(ex)
                    .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                    .withDetail("reason", "PostgreSQL connectivity check failed")
                    .build();
        }

        Instant now = clock.get();
        long staleThresholdMs = Math.max(
                MIN_STALE_POLL_THRESHOLD_MS,
                properties.scheduler().effectiveOutboxPollIntervalMs() * 20L);
        Instant lastPollAt = outboxDispatcher.getLastSuccessfulPollAt();
        if (lastPollAt == null) {
            long elapsedSinceStartMs = Math.max(0L, Duration.between(startedAt, now).toMillis());
            if (elapsedSinceStartMs > initialDelayMs + staleThresholdMs) {
                return Health.down()
                        .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                        .withDetail("elapsedSinceStartMs", elapsedSinceStartMs)
                        .withDetail("reason", "Scheduler has not completed its initial outbox poll within threshold")
                        .build();
            }
            return Health.up()
                    .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                    .withDetail("schedulerActive", true)
                    .withDetail("awaitingInitialPoll", true)
                    .withDetail("dbTime", dbNow.toString())
                    .build();
        }

        long pollAgeMs = Math.max(0L, Duration.between(lastPollAt, now).toMillis());
        if (pollAgeMs > staleThresholdMs) {
            return Health.down()
                    .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                    .withDetail("lastOutboxPollAt", lastPollAt.toString())
                    .withDetail("pollAgeMs", pollAgeMs)
                    .withDetail("staleThresholdMs", staleThresholdMs)
                    .withDetail("reason", "OutboxDispatcher polling loop is stale")
                    .build();
        }

        return Health.up()
                .withDetail("dispatcherId", outboxDispatcher.getDispatcherId())
                .withDetail("schedulerActive", true)
                .withDetail("lastOutboxPollAt", lastPollAt.toString())
                .withDetail("pollAgeMs", pollAgeMs)
                .withDetail("dbTime", dbNow.toString())
                .build();
    }
}
