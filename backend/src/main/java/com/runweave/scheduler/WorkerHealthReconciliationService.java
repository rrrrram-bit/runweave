package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.worker.WorkerRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;

/**
 * Periodically marks workers with expired heartbeats {@code OFFLINE} and resets
 * orphaned {@code active_jobs} counters when no {@code RUNNING} executions remain.
 */
@Component
@Profile({"scheduler", "all"})
public class WorkerHealthReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(WorkerHealthReconciliationService.class);

    private final WorkerRepository workerRepository;
    private final RunWeaveProperties properties;

    public WorkerHealthReconciliationService(
            WorkerRepository workerRepository,
            RunWeaveProperties properties
    ) {
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.reconcile-interval-ms:30000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    @Transactional
    public void reconcileWorkerHealth() {
        long ttlSeconds = properties.worker().heartbeatTtlSeconds();
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        Instant cutoff = dbNow.minusSeconds(ttlSeconds);

        int markedOffline = workerRepository.markStaleWorkersOffline(cutoff);
        int resetActiveJobs = workerRepository.resetOrphanedActiveJobs();

        if (markedOffline > 0 || resetActiveJobs > 0) {
            log.warn("Worker health reconciliation marked {} stale worker(s) OFFLINE and reset {} orphaned active_jobs count(s)",
                    markedOffline, resetActiveJobs);
        }
    }
}
