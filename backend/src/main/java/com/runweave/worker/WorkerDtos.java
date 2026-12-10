package com.runweave.worker;

import com.runweave.common.domain.WorkerStatus;

import java.time.Instant;
import java.util.List;

public final class WorkerDtos {

    private WorkerDtos() {}

    public record WorkerResponse(
            String id,
            String hostname,
            WorkerStatus status,
            String version,
            Instant registeredAt,
            Instant lastHeartbeatAt,
            int maxConcurrency,
            int activeJobs,
            int availableCapacity,
            long heartbeatAgeSeconds,
            boolean heartbeatHealthy
    ) {}

    public record WorkersPage(
            List<WorkerResponse> workers,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean hasNext
    ) {}
}
