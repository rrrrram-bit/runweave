package com.runweave.dashboard;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.JobRepository;
import com.runweave.job.JobScheduleRepository;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.worker.WorkerRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Provides read-only user-scoped and global administrative dashboard summaries
 * derived from PostgreSQL aggregate queries.
 */
@Service
@Profile({"api", "all"})
public class DashboardService {

    private final JobRepository jobRepository;
    private final JobScheduleRepository jobScheduleRepository;
    private final WorkerRepository workerRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final DeadLetterJobRepository deadLetterJobRepository;

    public DashboardService(
            JobRepository jobRepository,
            JobScheduleRepository jobScheduleRepository,
            WorkerRepository workerRepository,
            OutboxEventRepository outboxEventRepository,
            DeadLetterJobRepository deadLetterJobRepository
    ) {
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.jobScheduleRepository = Objects.requireNonNull(
                jobScheduleRepository, "jobScheduleRepository must not be null");
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.outboxEventRepository = Objects.requireNonNull(
                outboxEventRepository, "outboxEventRepository must not be null");
        this.deadLetterJobRepository = Objects.requireNonNull(
                deadLetterJobRepository, "deadLetterJobRepository must not be null");
    }

    @Transactional(readOnly = true)
    public DashboardDtos.UserDashboardSummary getUserSummary(AuthenticatedUser user) {
        Objects.requireNonNull(user, "user must not be null");
        Map<JobStatus, Long> jobCounts = aggregateJobCounts(jobRepository.countByStatusForUser(user.id()));
        long totalJobs = sumValues(jobCounts);
        long activeSchedules = jobScheduleRepository.countByCreatedByAndActiveTrue(user.id());
        long totalSchedules = jobScheduleRepository.countByCreatedBy(user.id());
        return new DashboardDtos.UserDashboardSummary(totalJobs, jobCounts, activeSchedules, totalSchedules);
    }

    @Transactional(readOnly = true)
    public DashboardDtos.AdminDashboardSummary getAdminSummary() {
        Map<JobStatus, Long> jobCounts = aggregateJobCounts(jobRepository.countByStatusGlobal());
        long totalJobs = sumValues(jobCounts);
        long activeSchedules = jobScheduleRepository.countByActiveTrue();
        DashboardDtos.WorkerFleetSummary workers = aggregateWorkerFleet();
        DashboardDtos.OutboxSummary outbox = aggregateOutbox();
        long unresolvedDlqCount = deadLetterJobRepository.countByReprocessedAtIsNull();
        return new DashboardDtos.AdminDashboardSummary(
                totalJobs,
                jobCounts,
                activeSchedules,
                workers,
                outbox,
                unresolvedDlqCount
        );
    }

    private DashboardDtos.WorkerFleetSummary aggregateWorkerFleet() {
        long activeWorkers = 0L;
        long drainingWorkers = 0L;
        long offlineWorkers = 0L;
        long activeWorkerCapacity = 0L;
        long activeWorkerJobs = 0L;
        long availableCapacity = 0L;
        long drainingWorkerJobs = 0L;
        long offlineWorkerJobs = 0L;

        for (Object[] row : workerRepository.summarizeFleetByStatus()) {
            WorkerStatus status = (WorkerStatus) row[0];
            long count = ((Number) row[1]).longValue();
            long capacity = ((Number) row[2]).longValue();
            long jobs = ((Number) row[3]).longValue();
            long freeCapacity = ((Number) row[4]).longValue();

            switch (status) {
                case ACTIVE -> {
                    activeWorkers = count;
                    activeWorkerCapacity = capacity;
                    activeWorkerJobs = jobs;
                    availableCapacity = freeCapacity;
                }
                case DRAINING -> {
                    drainingWorkers = count;
                    drainingWorkerJobs = jobs;
                }
                case OFFLINE -> {
                    offlineWorkers = count;
                    offlineWorkerJobs = jobs;
                }
            }
        }

        return new DashboardDtos.WorkerFleetSummary(
                activeWorkers,
                drainingWorkers,
                offlineWorkers,
                activeWorkerCapacity,
                activeWorkerJobs,
                availableCapacity,
                drainingWorkerJobs,
                offlineWorkerJobs
        );
    }

    private DashboardDtos.OutboxSummary aggregateOutbox() {
        EnumMap<OutboxStatus, Long> counts = new EnumMap<>(OutboxStatus.class);
        for (OutboxStatus status : OutboxStatus.values()) {
            counts.put(status, 0L);
        }
        for (Object[] row : outboxEventRepository.countByStatusGrouped()) {
            OutboxStatus status = (OutboxStatus) row[0];
            long count = ((Number) row[1]).longValue();
            counts.put(status, count);
        }
        long oldestPendingAgeSeconds = outboxEventRepository.findOldestPendingAgeSeconds();
        return new DashboardDtos.OutboxSummary(Collections.unmodifiableMap(counts), oldestPendingAgeSeconds);
    }

    private static Map<JobStatus, Long> aggregateJobCounts(List<Object[]> rows) {
        EnumMap<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
        for (JobStatus status : JobStatus.values()) {
            counts.put(status, 0L);
        }
        for (Object[] row : rows) {
            JobStatus status = (JobStatus) row[0];
            long count = ((Number) row[1]).longValue();
            counts.put(status, count);
        }
        return Collections.unmodifiableMap(counts);
    }

    private static long sumValues(Map<?, Long> counts) {
        long sum = 0L;
        for (long count : counts.values()) {
            sum += count;
        }
        return sum;
    }
}
