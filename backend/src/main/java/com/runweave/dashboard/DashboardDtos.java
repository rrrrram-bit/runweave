package com.runweave.dashboard;

import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.OutboxStatus;

import java.util.Map;

public final class DashboardDtos {

    private DashboardDtos() {}

    public record UserDashboardSummary(
            long totalJobs,
            Map<JobStatus, Long> jobCountsByStatus,
            long activeSchedules,
            long totalSchedules
    ) {}

    public record AdminDashboardSummary(
            long totalJobs,
            Map<JobStatus, Long> jobCountsByStatus,
            long activeSchedules,
            WorkerFleetSummary workers,
            OutboxSummary outbox,
            long unresolvedDlqCount
    ) {}

    public record WorkerFleetSummary(
            long activeWorkers,
            long drainingWorkers,
            long offlineWorkers,
            long activeWorkerCapacity,
            long activeWorkerJobs,
            long availableCapacity,
            long drainingWorkerJobs,
            long offlineWorkerJobs
    ) {}

    public record OutboxSummary(
            Map<OutboxStatus, Long> countsByStatus,
            long oldestPendingAgeSeconds
    ) {}
}
