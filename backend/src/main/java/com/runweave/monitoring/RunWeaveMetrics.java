package com.runweave.monitoring;

import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.worker.WorkerRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Registers read-only PostgreSQL-backed RunWeave operational gauges with Micrometer.
 */
@Component
public class RunWeaveMetrics implements MeterBinder {

    private final OutboxEventRepository outboxEventRepository;
    private final DeadLetterJobRepository deadLetterJobRepository;
    private final WorkerRepository workerRepository;

    public RunWeaveMetrics(OutboxEventRepository outboxEventRepository,
                           DeadLetterJobRepository deadLetterJobRepository,
                           WorkerRepository workerRepository) {
        this.outboxEventRepository = Objects.requireNonNull(
                outboxEventRepository, "outboxEventRepository must not be null");
        this.deadLetterJobRepository = Objects.requireNonNull(
                deadLetterJobRepository, "deadLetterJobRepository must not be null");
        this.workerRepository = Objects.requireNonNull(
                workerRepository, "workerRepository must not be null");
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        for (OutboxStatus status : OutboxStatus.values()) {
            Gauge.builder("runweave.outbox.events", this, metrics -> metrics.countOutboxByStatus(status))
                    .description("Current count of outbox events by status")
                    .tag("status", status.name())
                    .register(registry);
        }

        Gauge.builder("runweave.outbox.oldest.pending.age", this, RunWeaveMetrics::oldestPendingAgeSeconds)
                .description("Age in seconds of the oldest PENDING outbox event")
                .baseUnit("seconds")
                .register(registry);

        Gauge.builder("runweave.dlq.unresolved", this, RunWeaveMetrics::unresolvedDlqCount)
                .description("Current count of unresolved dead-letter queue entries")
                .register(registry);

        Gauge.builder("runweave.worker.capacity.available", this, RunWeaveMetrics::availableWorkerCapacity)
                .description("Available concurrency slots across ACTIVE workers")
                .register(registry);

        Gauge.builder("runweave.worker.active.jobs", this, RunWeaveMetrics::totalActiveWorkerJobs)
                .description("Total active jobs currently assigned across workers")
                .register(registry);
    }

    private double countOutboxByStatus(OutboxStatus status) {
        return outboxEventRepository.countByStatus(status);
    }

    private double oldestPendingAgeSeconds() {
        return outboxEventRepository.findOldestPendingAgeSeconds();
    }

    private double unresolvedDlqCount() {
        return deadLetterJobRepository.countByReprocessedAtIsNull();
    }

    private double availableWorkerCapacity() {
        long available = 0L;
        for (Object[] row : workerRepository.summarizeFleetByStatus()) {
            if (row[0] == WorkerStatus.ACTIVE) {
                available += ((Number) row[4]).longValue();
            }
        }
        return available;
    }

    private double totalActiveWorkerJobs() {
        long activeJobs = 0L;
        for (Object[] row : workerRepository.summarizeFleetByStatus()) {
            activeJobs += ((Number) row[3]).longValue();
        }
        return activeJobs;
    }
}
