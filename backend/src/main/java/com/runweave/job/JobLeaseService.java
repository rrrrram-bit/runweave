package com.runweave.job;

import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobStatus;
import com.runweave.outbox.OutboxPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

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

    public JobLeaseService(JobRepository jobRepository,
                           JobExecutionRepository executionRepository,
                           OutboxPublisher outboxPublisher) {
        this.jobRepository = jobRepository;
        this.executionRepository = executionRepository;
        this.outboxPublisher = outboxPublisher;
    }

    /**
     * Two-step atomic Reaper lock and post-lock clock_timestamp() revalidation.
     * Prevents concurrent worker renewal/completion and Reaper reclamation from both winning.
     */
    @Transactional
    public ReclaimResult tryReclaimExpiredLease(UUID jobId, UUID executionId, long leaseEpoch, Instant retryAt) {
        Optional<Job> lockedOpt = jobRepository.lockForReaper(jobId, executionId, leaseEpoch);
        if (lockedOpt.isEmpty()) {
            return new ReclaimResult(ReclaimOutcome.NOT_FOUND_OR_CHANGED, null);
        }

        Job job = lockedOpt.get();
        Boolean expired = jobRepository.isLeaseStillExpired(jobId);
        if (expired == null || !expired) {
            return new ReclaimResult(ReclaimOutcome.STILL_VALID, job.getLeaseExpiresAt());
        }

        executionRepository.findById(executionId).ifPresent(exec -> {
            if (exec.getStatus() == ExecutionStatus.RUNNING) {
                exec.setStatus(ExecutionStatus.TIMED_OUT);
                exec.setFinishedAt(Instant.now());
                exec.setErrorMessage("Worker lease expired");
                executionRepository.save(exec);
            }
        });

        job.setActiveExecutionId(null);
        job.setLeaseOwner(null);
        job.setLeaseToken(null);
        job.setLeaseExpiresAt(null);

        if (job.getRetryCount() < job.getMaxRetries()) {
            job.setStatus(JobStatus.RETRY_SCHEDULED);
            job.setRetryCount(job.getRetryCount() + 1);
            job.setNextRunAt(retryAt);
            jobRepository.save(job);
            outboxPublisher.enqueueDelayed(job.getId(), job.getPriority(), retryAt);
            return new ReclaimResult(ReclaimOutcome.RECLAIMED_FOR_RETRY, null);
        } else {
            job.setStatus(JobStatus.DEAD_LETTER);
            jobRepository.save(job);
            return new ReclaimResult(ReclaimOutcome.MOVED_TO_DEAD_LETTER, null);
        }
    }
}
