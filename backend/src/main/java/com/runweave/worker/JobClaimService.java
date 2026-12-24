package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Atomically claims the next eligible queued job in PostgreSQL following the global lock order
 * {@code jobs -> workers -> job_executions}.
 */
@Service
@Profile({"worker", "all"})
public class JobClaimService {

    private static final Logger log = LoggerFactory.getLogger(JobClaimService.class);

    private final JobRepository jobRepository;
    private final WorkerRepository workerRepository;
    private final JobExecutionRepository jobExecutionRepository;
    private final RunWeaveProperties properties;
    private final TransactionTemplate txTemplate;

    public JobClaimService(
            JobRepository jobRepository,
            WorkerRepository workerRepository,
            JobExecutionRepository jobExecutionRepository,
            RunWeaveProperties properties,
            PlatformTransactionManager transactionManager
    ) {
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.jobExecutionRepository = Objects.requireNonNull(
                jobExecutionRepository, "jobExecutionRepository must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.txTemplate = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
        this.txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * Attempts to atomically claim the highest-priority eligible {@code QUEUED} job for {@code workerId}.
     * Executes in its own {@code REQUIRES_NEW} transaction without touching Redis.
     */
    public Optional<ClaimedJob> tryClaimNext(String workerId) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }

        ClaimedJob claimed = txTemplate.execute(status -> claimInsideTransaction(workerId));
        return Optional.ofNullable(claimed);
    }

    private ClaimedJob claimInsideTransaction(String workerId) {
        // Lock order step 1: jobs (FOR UPDATE SKIP LOCKED)
        Optional<Job> candidateOpt = jobRepository.lockNextQueuedJob();
        if (candidateOpt.isEmpty()) {
            return null;
        }
        Job job = candidateOpt.get();

        // Lock order step 2: workers (conditional capacity reservation; returns 0 if inactive/full)
        int reserved = workerRepository.reserveCapacity(workerId);
        if (reserved == 0) {
            return null;
        }

        UUID executionId = UUID.randomUUID();
        UUID leaseToken = UUID.randomUUID();
        int attemptNumber = jobExecutionRepository.findNextAttemptNumber(job.getId());
        long nextLeaseEpoch = job.getLeaseEpoch() + 1L;
        long leaseDurationMs = properties.worker().effectiveLeaseDurationMs();
        // Capture conservative monotonic start before updating PostgreSQL lease_expires_at.
        long claimStartedNanos = System.nanoTime();

        int updatedRows = jobRepository.claimJob(
                job.getId(), executionId, workerId, leaseToken, leaseDurationMs);
        if (updatedRows != 1) {
            throw new IllegalStateException(
                    "Expected claimJob to update 1 row for job " + job.getId() + " but updated " + updatedRows);
        }

        // Lock order step 3: job_executions (satisfied with deferred FK fk_jobs_active_execution)
        JobExecution execution = new JobExecution();
        execution.setId(executionId);
        execution.setJobId(job.getId());
        execution.setWorkerId(workerId);
        execution.setLeaseEpoch(nextLeaseEpoch);
        execution.setLeaseToken(leaseToken);
        execution.setAttemptNumber(attemptNumber);
        execution.setStatus(ExecutionStatus.RUNNING);
        jobExecutionRepository.saveAndFlush(execution);

        Instant leaseExpiresAt = jobRepository.findLeaseExpiresAtById(job.getId())
                .orElseThrow(() -> new IllegalStateException(
                        "Missing lease_expires_at after claiming job " + job.getId()));

        log.debug("Worker {} claimed job {} execution {} (attempt={}, epoch={})",
                workerId, job.getId(), executionId, attemptNumber, nextLeaseEpoch);

        return new ClaimedJob(
                job.getId(),
                executionId,
                workerId,
                job.getJobType(),
                job.getPayload(),
                attemptNumber,
                nextLeaseEpoch,
                leaseToken,
                leaseExpiresAt,
                job.getTimeoutMs(),
                job.getIdempotencyKey(),
                claimStartedNanos
        );
    }
}
