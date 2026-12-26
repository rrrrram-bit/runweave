package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.dao.DataAccessResourceFailureException;

import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WorkerHealthIndicatorUnitTest {

    private static final String WORKER_ID = "worker-node-1";

    private WorkerRegistrationService registrationService;
    private WorkerPoller workerPoller;
    private WorkerRepository workerRepository;
    private WorkerHealthIndicator indicator;

    @BeforeEach
    void setUp() {
        registrationService = mock(WorkerRegistrationService.class);
        workerPoller = mock(WorkerPoller.class);
        workerRepository = mock(WorkerRepository.class);

        when(registrationService.getWorkerId()).thenReturn(WORKER_ID);
        when(registrationService.isRunning()).thenReturn(true);
        when(registrationService.isRegistered()).thenReturn(true);
        when(registrationService.isOfflineDetected()).thenReturn(false);
        when(workerPoller.isRunning()).thenReturn(true);

        RunWeaveProperties properties = new RunWeaveProperties(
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

        indicator = new WorkerHealthIndicator(registrationService, workerPoller, workerRepository, properties);
    }

    @Test
    void returnsUpWhenActiveWithFreshHeartbeat() {
        Instant now = Instant.parse("2026-12-25T12:00:00Z");
        Worker worker = workerWith(WorkerStatus.ACTIVE, now.minusSeconds(5));
        when(workerRepository.findById(WORKER_ID)).thenReturn(Optional.of(worker));
        when(workerRepository.currentDatabaseTimestamp()).thenReturn(now);

        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("workerId", WORKER_ID);
        assertThat(health.getDetails()).containsEntry("status", "ACTIVE");
        assertThat(health.getDetails()).containsEntry("heartbeatAgeSeconds", 5L);
    }

    @Test
    void returnsDownWhenMarkedOfflineInDatabase() {
        Instant now = Instant.parse("2026-12-25T12:00:00Z");
        Worker worker = workerWith(WorkerStatus.OFFLINE, now.minusSeconds(5));
        when(workerRepository.findById(WORKER_ID)).thenReturn(Optional.of(worker));
        when(workerRepository.currentDatabaseTimestamp()).thenReturn(now);

        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("status", "OFFLINE");
    }

    @Test
    void returnsDownWhenHeartbeatIsStale() {
        Instant now = Instant.parse("2026-12-25T12:00:00Z");
        Worker worker = workerWith(WorkerStatus.ACTIVE, now.minusSeconds(31));
        when(workerRepository.findById(WORKER_ID)).thenReturn(Optional.of(worker));
        when(workerRepository.currentDatabaseTimestamp()).thenReturn(now);

        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("heartbeatAgeSeconds", 31L);
        assertThat(health.getDetails()).containsEntry("reason", "Worker heartbeat exceeded TTL");
    }

    @Test
    void returnsDownWhenOfflineDetectedLocallyOrPollerStopped() {
        when(registrationService.isOfflineDetected()).thenReturn(true);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);

        when(registrationService.isOfflineDetected()).thenReturn(false);
        when(workerPoller.isRunning()).thenReturn(false);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void returnsOutOfServiceWhenDrainingAndDownOnDatabaseError() {
        Instant now = Instant.parse("2026-12-25T12:00:00Z");
        Worker worker = workerWith(WorkerStatus.DRAINING, now.minusSeconds(2));
        when(workerRepository.findById(WORKER_ID)).thenReturn(Optional.of(worker));
        when(workerRepository.currentDatabaseTimestamp()).thenReturn(now);

        assertThat(indicator.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);

        when(workerRepository.findById(WORKER_ID)).thenThrow(new DataAccessResourceFailureException("db down"));
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void returnsDownWithClearReasonWhenLastHeartbeatAtIsNull() {
        Worker worker = workerWith(WorkerStatus.ACTIVE, null);
        when(workerRepository.findById(WORKER_ID)).thenReturn(Optional.of(worker));

        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("workerId", WORKER_ID);
        assertThat(health.getDetails()).containsEntry("status", "ACTIVE");
        assertThat(health.getDetails()).containsEntry("reason", "Worker heartbeat timestamp is missing");
        assertThat(health.getDetails()).doesNotContainKey("error");
    }

    private static Worker workerWith(WorkerStatus status, Instant lastHeartbeatAt) {
        Worker worker = new Worker();
        worker.setId(WORKER_ID);
        worker.setHostname("worker-host");
        worker.setStatus(status);
        worker.setMaxConcurrency(10);
        worker.setActiveJobs(0);
        worker.setLastHeartbeatAt(lastHeartbeatAt);
        return worker;
    }
}
