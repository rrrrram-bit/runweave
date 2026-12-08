package com.runweave.job;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobStatus;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.outbox.OutboxPublisher;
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
    private final JobExecutionRepository executionRepository;
    private final OutboxPublisher outboxPublisher;
    private final DeadLetterJobRepository deadLetterJobRepository;
    private final RunWeaveProperties properties;

    public JobLeaseService(JobRepository jobRepository,
                           JobExecutionRepository executionRepository,
                           OutboxPublisher outboxPublisher,
                           DeadLetterJobRepository deadLetterJobRepository,
                           RunWeaveProperties properties) {
        this.jobRepository = jobRepository;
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
     * Two-step atomic Reaper lock and post-lock clock_timestamp() revalidation.
     * Prevents concurrent worker renewal/completion and Reaper reclamation from both winning.
     */
    @Transactional
    public ReclaimResult tryReclaimExpiredLease(UUID jobId, UUID executionId, long leaseEpoch, Instant explicitRetryAt) {
        Optional<Job> lockedOpt = jobRepository.lockForReaper(jobId, executionId, leaseEpoch);
        if (lockedOpt.isEmpty()) {
            return new ReclaimResult(ReclaimOutcome.NOT_FOUND_OR_CHANGED, null);
        }

        Job job = lockedOpt.get();
        Boolean expired = jobRepository.isLeaseStillExpired(jobId);
        if (expired == null || !expired) {
            return new ReclaimResult(ReclaimOutcome.STILL_VALID, job.getLeaseExpiresAt());
        }

        Instant now = Instant.now();
        executionRepository.findById(executionId).ifPresent(exec -> {
            if (exec.getStatus() == ExecutionStatus.RUNNING) {
                exec.setStatus(ExecutionStatus.TIMED_OUT);
                exec.setFinishedAt(now);
                if (exec.getStartedAt() != null) {
                    exec.setDurationMs(Math.max(0L, now.toEpochMilli() - exec.getStartedAt().toEpochMilli()));
                }
                exec.setErrorMessage("Worker lease expired");
                executionRepository.save(exec);
            }
        });

        job.setActiveExecutionId(null);
        job.setLeaseOwner(null);
        job.setLeaseToken(null);
        job.setLeaseExpiresAt(null);
        job.setUpdatedAt(now);

        if (job.getRetryCount() < job.getMaxRetries()) {
            Instant retryAt = explicitRetryAt != null ? explicitRetryAt : computeNextRetryAt(job, now);
            job.setStatus(JobStatus.RETRY_SCHEDULED);
            job.setRetryCount(job.getRetryCount() + 1);
            job.setNextRunAt(retryAt);
            jobRepository.save(job);
            outboxPublisher.enqueueDelayed(job.getId(), job.getPriority(), retryAt);
            return new ReclaimResult(ReclaimOutcome.RECLAIMED_FOR_RETRY, null);
        } else {
            job.setStatus(JobStatus.DEAD_LETTER);
            job.setNextRunAt(null);
            jobRepository.save(job);

            int totalAttempts = Math.max(1, job.getRetryCount() + 1);
            DeadLetterJob dlq = new DeadLetterJob();
            dlq.setJobId(job.getId());
            dlq.setLastExecutionId(executionId);
            dlq.setJobSnapshot(buildJobSnapshot(job));
            dlq.setFailureReason("Worker lease expired after " + totalAttempts + " attempt(s)");
            dlq.setStackTrace(null);
            dlq.setTotalAttempts(totalAttempts);
            dlq.setFailedAt(now);
            deadLetterJobRepository.save(dlq);

            return new ReclaimResult(ReclaimOutcome.MOVED_TO_DEAD_LETTER, null);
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

    private Map<String, Object> buildJobSnapshot(Job job) {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("jobId", job.getId().toString());
        snapshot.put("name", job.getName());
        snapshot.put("jobType", job.getJobType().name());
        snapshot.put("priority", job.getPriority().name());
        snapshot.put("scheduleType", job.getScheduleType().name());
        snapshot.put("maxRetries", job.getMaxRetries());
        snapshot.put("retryCount", job.getRetryCount());
        snapshot.put("timeoutMs", job.getTimeoutMs());
        snapshot.put("payload", job.getPayload() != null ? job.getPayload() : Map.of());
        return snapshot;
    }
}
