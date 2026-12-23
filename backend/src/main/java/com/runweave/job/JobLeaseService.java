package com.runweave.job;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.security.LogRedactor;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.outbox.OutboxPublisher;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class JobLeaseService {

    public enum ReclaimOutcome {
        NOT_FOUND_OR_CHANGED,
        STILL_VALID,
        RECLAIMED_FOR_RETRY,
        MOVED_TO_DEAD_LETTER
    }

    public record ReclaimResult(ReclaimOutcome outcome, Instant authoritativeLeaseExpiresAt) {}

    private final JobRepository jobRepository;
    private final WorkerRepository workerRepository;
    private final JobExecutionRepository executionRepository;
    private final OutboxPublisher outboxPublisher;
    private final DeadLetterJobRepository deadLetterJobRepository;
    private final RunWeaveProperties properties;

    public JobLeaseService(JobRepository jobRepository,
                           WorkerRepository workerRepository,
                           JobExecutionRepository executionRepository,
                           OutboxPublisher outboxPublisher,
                           DeadLetterJobRepository deadLetterJobRepository,
                           RunWeaveProperties properties) {
        this.jobRepository = jobRepository;
        this.workerRepository = workerRepository;
        this.executionRepository = executionRepository;
        this.outboxPublisher = outboxPublisher;
        this.deadLetterJobRepository = deadLetterJobRepository;
        this.properties = properties;
    }

    @Transactional
    public ReclaimResult tryReclaimExpiredLease(UUID jobId, UUID executionId, long leaseEpoch) {
        return tryReclaimExpiredLease(jobId, executionId, leaseEpoch, null);
    }

    /**
     * Atomic Reaper reclamation following the global lock order: jobs -> workers -> job_executions.
     * Revalidates ownership and lease expiry with PostgreSQL clock_timestamp() after acquiring locks,
     * marks the execution TIMED_OUT, transitions the job to RETRY_SCHEDULED or DEAD_LETTER,
     * and conditionally releases worker capacity.
     */
    @Transactional
    public ReclaimResult tryReclaimExpiredLease(UUID jobId, UUID executionId, long leaseEpoch, Instant explicitRetryAt) {
        // Global lock order: 1. jobs -> 2. workers -> 3. job_executions
        Optional<Job> lockedOpt = jobRepository.lockByIdForFinalization(jobId);
        if (lockedOpt.isEmpty()) {
            return new ReclaimResult(ReclaimOutcome.NOT_FOUND_OR_CHANGED, null);
        }

        Job job = lockedOpt.get();
        if (job.getStatus() != JobStatus.RUNNING
                || job.getActiveExecutionId() == null
                || !job.getActiveExecutionId().equals(executionId)
                || job.getLeaseOwner() == null
                || job.getLeaseOwner().isBlank()
                || job.getLeaseEpoch() != leaseEpoch
                || job.getLeaseToken() == null) {
            return new ReclaimResult(ReclaimOutcome.NOT_FOUND_OR_CHANGED, null);
        }

        Boolean expired = jobRepository.isLeaseStillExpired(jobId);
        if (expired == null || !expired) {
            return new ReclaimResult(ReclaimOutcome.STILL_VALID, job.getLeaseExpiresAt());
        }

        String workerId = job.getLeaseOwner();
        UUID leaseToken = job.getLeaseToken();

        // Global lock order: 2. workers
        Worker worker = workerRepository.lockById(workerId).orElseThrow(() ->
                new IllegalStateException("Cannot reclaim job " + jobId + ": owning worker " + workerId + " not found"));

        // Global lock order: 3. job_executions
        JobExecution execution = executionRepository.lockByIdForUpdate(executionId).orElseThrow(() ->
                new IllegalStateException("Cannot reclaim job " + jobId + ": active execution " + executionId + " not found"));

        if (execution.getStatus() != ExecutionStatus.RUNNING
                || !jobId.equals(execution.getJobId())
                || !workerId.equals(execution.getWorkerId())
                || execution.getLeaseEpoch() != leaseEpoch
                || !leaseToken.equals(execution.getLeaseToken())) {
            throw new IllegalStateException(
                    "Execution " + executionId + " for job " + jobId + " does not match active lease metadata");
        }

        int execUpdated = executionRepository.markFailedOrTimedOutFenced(
                executionId, jobId, workerId, leaseEpoch, leaseToken,
                ExecutionStatus.TIMED_OUT.name(), "Worker lease expired");
        requireSingleRow(execUpdated, "markFailedOrTimedOutFenced", jobId, executionId);

        Instant dbNow = jobRepository.currentDatabaseTimestamp();
        ReclaimOutcome outcome;
        if (job.getRetryCount() < job.getMaxRetries()) {
            Instant retryAt = explicitRetryAt != null ? explicitRetryAt : computeNextRetryAt(job, dbNow);
            int jobUpdated = jobRepository.markRetryScheduledExpiredFenced(
                    jobId, executionId, workerId, leaseEpoch, leaseToken, retryAt);
            requireSingleRow(jobUpdated, "markRetryScheduledExpiredFenced", jobId, executionId);
            outboxPublisher.enqueueDelayed(job.getId(), job.getPriority(), retryAt);
            outcome = ReclaimOutcome.RECLAIMED_FOR_RETRY;
        } else {
            int jobUpdated = jobRepository.markDeadLetterExpiredFenced(
                    jobId, executionId, workerId, leaseEpoch, leaseToken);
            requireSingleRow(jobUpdated, "markDeadLetterExpiredFenced", jobId, executionId);

            int totalAttempts = Math.max(execution.getAttemptNumber(), job.getRetryCount() + 1);
            DeadLetterJob dlq = new DeadLetterJob();
            dlq.setJobId(job.getId());
            dlq.setLastExecutionId(executionId);
            dlq.setJobSnapshot(buildRedactedJobSnapshot(job));
            dlq.setFailureReason("Worker lease expired after " + totalAttempts + " attempt(s)");
            dlq.setStackTrace(null);
            dlq.setTotalAttempts(totalAttempts);
            dlq.setFailedAt(dbNow);
            deadLetterJobRepository.save(dlq);

            outcome = ReclaimOutcome.MOVED_TO_DEAD_LETTER;
        }

        int workerUpdated = workerRepository.releaseCapacity(worker.getId());
        requireSingleRow(workerUpdated, "releaseCapacity", jobId, executionId);

        return new ReclaimResult(outcome, null);
    }

    private static void requireSingleRow(int updated, String operation, UUID jobId, UUID executionId) {
        if (updated != 1) {
            throw new IllegalStateException(
                    "Expected " + operation + " to affect 1 row for job " + jobId
                            + " execution " + executionId + " but affected " + updated);
        }
    }

    public Instant computeNextRetryAt(Job job, Instant now) {
        long maxDelay = properties.retry() != null && properties.retry().maxDelayMs() > 0
                ? properties.retry().maxDelayMs()
                : 300_000L;
        double rawDelay = job.getInitialBackoffMs() * Math.pow(job.getBackoffMultiplier(), job.getRetryCount());
        long cappedBase = (long) Math.min(maxDelay, Math.max(1.0, rawDelay));
        double jitterFactor = ThreadLocalRandom.current().nextDouble(-0.2, 0.2);
        long delayWithJitter = Math.max(100L, Math.round(cappedBase * (1.0 + jitterFactor)));
        return now.plusMillis(delayWithJitter);
    }

    public static Map<String, Object> buildRedactedJobSnapshot(Job job) {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("jobId", job.getId().toString());
        snapshot.put("name", job.getName());
        snapshot.put("jobType", job.getJobType().name());
        snapshot.put("priority", job.getPriority().name());
        snapshot.put("scheduleType", job.getScheduleType().name());
        snapshot.put("maxRetries", job.getMaxRetries());
        snapshot.put("retryCount", job.getRetryCount());
        snapshot.put("timeoutMs", job.getTimeoutMs());
        Map<String, Object> sanitizedPayload = job.getPayload() != null
                ? LogRedactor.redactMetadata(job.getPayload())
                : Map.of();
        snapshot.put("payload", sanitizedPayload);
        return snapshot;
    }
}
