package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.worker.WorkerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Instant;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SchedulerHealthIndicatorUnitTest {

    private OutboxDispatcher outboxDispatcher;
    private ObjectProvider<ThreadPoolTaskScheduler> schedulerProvider;
    private ThreadPoolTaskScheduler taskScheduler;
    private ScheduledExecutorService executorService;
    private WorkerRepository workerRepository;
    private RunWeaveProperties properties;
    private AtomicReference<Instant> clockRef;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        outboxDispatcher = mock(OutboxDispatcher.class);
        when(outboxDispatcher.getDispatcherId()).thenReturn("sched-unit-1");

        schedulerProvider = mock(ObjectProvider.class);
        taskScheduler = mock(ThreadPoolTaskScheduler.class);
        executorService = mock(ScheduledExecutorService.class);
        when(schedulerProvider.getIfAvailable()).thenReturn(taskScheduler);
        when(taskScheduler.getScheduledExecutor()).thenReturn(executorService);
        when(executorService.isShutdown()).thenReturn(false);
        when(executorService.isTerminated()).thenReturn(false);

        workerRepository = mock(WorkerRepository.class);
        clockRef = new AtomicReference<>(Instant.parse("2026-12-25T12:00:00Z"));
        when(workerRepository.currentDatabaseTimestamp()).thenAnswer(inv -> clockRef.get());

        properties = new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(10, 250, 10_000, 30, 5_000, 60_000),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 50),
                new RunWeaveProperties.RetryProperties(300_000),
                new RunWeaveProperties.RateLimitProperties(false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60))
        );
    }

    @Test
    void returnsUpWhenExecutorActiveDatabaseReachableAndPollsFresh() {
        SchedulerHealthIndicator indicator = new SchedulerHealthIndicator(
                outboxDispatcher, schedulerProvider, workerRepository, properties, 0L, clockRef::get);

        when(outboxDispatcher.getLastSuccessfulPollAt()).thenReturn(clockRef.get().minusSeconds(2));
        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("schedulerActive", true);
    }

    @Test
    void returnsDownWhenOutboxPollingStallsPastThreshold() {
        SchedulerHealthIndicator indicator = new SchedulerHealthIndicator(
                outboxDispatcher, schedulerProvider, workerRepository, properties, 0L, clockRef::get);

        when(outboxDispatcher.getLastSuccessfulPollAt()).thenReturn(clockRef.get().minusSeconds(45));
        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("reason", "OutboxDispatcher polling loop is stale");
    }

    @Test
    void returnsDownWhenExecutorShutDownOrDatabaseFails() {
        SchedulerHealthIndicator indicator = new SchedulerHealthIndicator(
                outboxDispatcher, schedulerProvider, workerRepository, properties, 0L, clockRef::get);

        when(executorService.isShutdown()).thenReturn(true);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);

        when(executorService.isShutdown()).thenReturn(false);
        when(workerRepository.currentDatabaseTimestamp()).thenThrow(new DataAccessResourceFailureException("db error"));
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }
}
