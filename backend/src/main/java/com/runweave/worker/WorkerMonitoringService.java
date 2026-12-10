package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ResourceNotFoundException;
import org.springframework.context.annotation.Profile;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Read-only worker fleet monitoring service backed by authoritative PostgreSQL state.
 */
@Service
@Profile({"api", "all"})
public class WorkerMonitoringService {

    private final WorkerRepository workerRepository;
    private final RunWeaveProperties properties;

    public WorkerMonitoringService(WorkerRepository workerRepository, RunWeaveProperties properties) {
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Transactional(readOnly = true)
    public WorkerDtos.WorkersPage listWorkers(int page, int size) {
        if (page < 0) {
            throw new BadRequestException("invalid-pagination", "page must be greater than or equal to 0");
        }
        if (size < 1 || size > 100) {
            throw new BadRequestException("invalid-pagination", "size must be between 1 and 100");
        }

        Page<Worker> result = workerRepository.findAllByOrderByLastHeartbeatAtDescIdAsc(PageRequest.of(page, size));
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        long heartbeatTtlSeconds = properties.worker().heartbeatTtlSeconds();

        List<WorkerDtos.WorkerResponse> workers = result.getContent()
                .stream()
                .map(worker -> toResponse(worker, dbNow, heartbeatTtlSeconds))
                .toList();

        return new WorkerDtos.WorkersPage(
                workers,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.hasNext()
        );
    }

    @Transactional(readOnly = true)
    public WorkerDtos.WorkerResponse getWorker(String workerId) {
        Worker worker = workerRepository.findById(workerId)
                .orElseThrow(() -> new ResourceNotFoundException("Worker not found"));
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        return toResponse(worker, dbNow, properties.worker().heartbeatTtlSeconds());
    }

    static WorkerDtos.WorkerResponse toResponse(Worker worker, Instant currentTime, long heartbeatTtlSeconds) {
        int availableCapacity = Math.max(0, worker.getMaxConcurrency() - worker.getActiveJobs());
        Duration elapsed = Duration.between(worker.getLastHeartbeatAt(), currentTime);
        long heartbeatAgeSeconds = Math.max(0L, elapsed.getSeconds());
        boolean withinTtl = elapsed.compareTo(Duration.ofSeconds(heartbeatTtlSeconds)) <= 0;
        boolean heartbeatHealthy = (worker.getStatus() == WorkerStatus.ACTIVE
                || worker.getStatus() == WorkerStatus.DRAINING)
                && withinTtl;

        return new WorkerDtos.WorkerResponse(
                worker.getId(),
                worker.getHostname(),
                worker.getStatus(),
                worker.getVersion(),
                worker.getRegisteredAt(),
                worker.getLastHeartbeatAt(),
                worker.getMaxConcurrency(),
                worker.getActiveJobs(),
                availableCapacity,
                heartbeatAgeSeconds,
                heartbeatHealthy
        );
    }
}
