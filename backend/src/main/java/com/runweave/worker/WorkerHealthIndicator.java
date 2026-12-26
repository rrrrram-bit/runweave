package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Operational Actuator health indicator for standalone {@code worker} processes.
 *
 * <p>Reports {@code DOWN} when the worker is unregistered, marked {@code OFFLINE} locally or in
 * PostgreSQL, has a stopped poller, or has a heartbeat older than {@code heartbeatTtlSeconds}.</p>
 */
@Component("worker")
@Profile("worker")
public class WorkerHealthIndicator implements HealthIndicator {

    private final WorkerRegistrationService registrationService;
    private final WorkerPoller workerPoller;
    private final WorkerRepository workerRepository;
    private final RunWeaveProperties properties;

    public WorkerHealthIndicator(WorkerRegistrationService registrationService,
                                 WorkerPoller workerPoller,
                                 WorkerRepository workerRepository,
                                 RunWeaveProperties properties) {
        this.registrationService = Objects.requireNonNull(registrationService, "registrationService must not be null");
        this.workerPoller = Objects.requireNonNull(workerPoller, "workerPoller must not be null");
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public Health health() {
        String workerId = registrationService.getWorkerId();
        if (registrationService.isOfflineDetected()
                || !registrationService.isRunning()
                || !registrationService.isRegistered()) {
            return Health.down()
                    .withDetail("workerId", workerId)
                    .withDetail("registered", registrationService.isRegistered())
                    .withDetail("running", registrationService.isRunning())
                    .withDetail("offlineDetected", registrationService.isOfflineDetected())
                    .withDetail("reason", "Worker registration is not active")
                    .build();
        }
        if (!workerPoller.isRunning()) {
            return Health.down()
                    .withDetail("workerId", workerId)
                    .withDetail("pollerRunning", false)
                    .withDetail("reason", "WorkerPoller is not running")
                    .build();
        }

        long ttlSeconds = properties.worker().heartbeatTtlSeconds();
        try {
            Optional<Worker> workerOpt = workerRepository.findById(workerId);
            if (workerOpt.isEmpty()) {
                return Health.down()
                        .withDetail("workerId", workerId)
                        .withDetail("reason", "Worker record missing in PostgreSQL")
                        .build();
            }

            Worker worker = workerOpt.get();
            Instant lastHeartbeatAt = worker.getLastHeartbeatAt();
            if (lastHeartbeatAt == null) {
                return Health.down()
                        .withDetail("workerId", workerId)
                        .withDetail("status", worker.getStatus() != null ? worker.getStatus().name() : "UNKNOWN")
                        .withDetail("reason", "Worker heartbeat timestamp is missing")
                        .build();
            }

            Instant dbNow = workerRepository.currentDatabaseTimestamp();
            Duration age = Duration.between(lastHeartbeatAt, dbNow);
            long ageMs = Math.max(0L, age.toMillis());
            long ageSeconds = ageMs / 1000L;

            if (worker.getStatus() == WorkerStatus.OFFLINE) {
                return Health.down()
                        .withDetail("workerId", workerId)
                        .withDetail("status", WorkerStatus.OFFLINE.name())
                        .withDetail("heartbeatAgeSeconds", ageSeconds)
                        .withDetail("heartbeatTtlSeconds", ttlSeconds)
                        .withDetail("reason", "Worker status is OFFLINE in PostgreSQL")
                        .build();
            }

            if (ageMs >= ttlSeconds * 1000L) {
                return Health.down()
                        .withDetail("workerId", workerId)
                        .withDetail("status", worker.getStatus().name())
                        .withDetail("heartbeatAgeSeconds", ageSeconds)
                        .withDetail("heartbeatTtlSeconds", ttlSeconds)
                        .withDetail("reason", "Worker heartbeat exceeded TTL")
                        .build();
            }

            if (worker.getStatus() == WorkerStatus.DRAINING) {
                return Health.outOfService()
                        .withDetail("workerId", workerId)
                        .withDetail("status", WorkerStatus.DRAINING.name())
                        .withDetail("heartbeatAgeSeconds", ageSeconds)
                        .withDetail("activeJobs", worker.getActiveJobs())
                        .build();
            }

            return Health.up()
                    .withDetail("workerId", workerId)
                    .withDetail("status", worker.getStatus().name())
                    .withDetail("heartbeatAgeSeconds", ageSeconds)
                    .withDetail("heartbeatTtlSeconds", ttlSeconds)
                    .withDetail("activeJobs", worker.getActiveJobs())
                    .withDetail("maxConcurrency", worker.getMaxConcurrency())
                    .build();
        } catch (RuntimeException ex) {
            return Health.down(ex)
                    .withDetail("workerId", workerId)
                    .withDetail("reason", "Failed to query worker health from PostgreSQL")
                    .build();
        }
    }
}
