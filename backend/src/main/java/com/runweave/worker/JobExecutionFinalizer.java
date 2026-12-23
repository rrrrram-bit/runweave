package com.runweave.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.artifact.ArtifactRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.security.LogRedactor;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Performs fenced terminal job/execution finalization in a short {@code REQUIRES_NEW} transaction
 * following the global lock order {@code jobs -> workers -> job_executions}.
 */
@Service
@Profile({"worker", "all"})
public class JobExecutionFinalizer {

    private static final Logger log = LoggerFactory.getLogger(JobExecutionFinalizer.class);
    private static final int MAX_ERROR_MESSAGE_LENGTH = 2000;

    private final JobRepository jobRepository;
    private final WorkerRepository workerRepository;
    private final JobExecutionRepository jobExecutionRepository;
    private final JobLeaseService jobLeaseService;
    private final OutboxPublisher outboxPublisher;
    private final DeadLetterJobRepository deadLetterJobRepository;
    private final ArtifactRepository artifactRepository;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate txTemplate;

    public JobExecutionFinalizer(
            JobRepository jobRepository,
            WorkerRepository workerRepository,
            JobExecutionRepository jobExecutionRepository,
            JobLeaseService jobLeaseService,
            OutboxPublisher outboxPublisher,
            DeadLetterJobRepository deadLetterJobRepository,
            ArtifactRepository artifactRepository,
            ObjectMapper objectMapper,
            PlatformTransactionManager transactionManager
    ) {
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.workerRepository = Objects.requireNonNull(workerRepository, "workerRepository must not be null");
        this.jobExecutionRepository = Objects.requireNonNull(
                jobExecutionRepository, "jobExecutionRepository must not be null");
        this.jobLeaseService = Objects.requireNonNull(jobLeaseService, "jobLeaseService must not be null");
        this.outboxPublisher = Objects.requireNonNull(outboxPublisher, "outboxPublisher must not be null");
        this.deadLetterJobRepository = Objects.requireNonNull(
                deadLetterJobRepository, "deadLetterJobRepository must not be null");
        this.artifactRepository = Objects.requireNonNull(
                artifactRepository, "artifactRepository must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.txTemplate = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
        this.txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public FinalizationResult finalizeSuccess(ClaimedJob claim, Map<String, Object> resultSummary) {
        Objects.requireNonNull(claim, "claim must not be null");
        String summaryJson = serializeSummary(resultSummary);
        return txTemplate.execute(status -> doFinalizeSuccess(claim, summaryJson));
    }

    public FinalizationResult finalizeFailure(
            ClaimedJob claim,
            String errorMessage,
            boolean retryable,
            boolean timedOut
    ) {
        Objects.requireNonNull(claim, "claim must not be null");
        String sanitizedError = sanitizeErrorMessage(errorMessage, timedOut);
        return txTemplate.execute(status -> doFinalizeFailure(claim, sanitizedError, retryable, timedOut));
    }

    private FinalizationResult doFinalizeSuccess(ClaimedJob claim, String summaryJson) {
        LockedContext locked = lockAndValidate(claim);
        if (locked == null) {
            return FinalizationResult.of(FinalizationOutcome.FENCED_OUT, claim);
        }

        int execUpdated = jobExecutionRepository.markSucceededFenced(
                claim.executionId(), claim.jobId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), summaryJson);
        requireSingleRow(execUpdated, "markSucceededFenced", claim);

        int jobUpdated = jobRepository.markCompletedFenced(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken());
        requireSingleRow(jobUpdated, "markCompletedFenced", claim);

        int promotedArtifacts = artifactRepository.promoteStagedToReady(claim.executionId(), claim.jobId());
        if (locked.job().getJobType() == JobType.REPORT_GENERATION && promotedArtifacts != 1) {
            throw new IllegalStateException(
                    "Expected exactly 1 staged artifact to promote for REPORT_GENERATION job "
                            + claim.jobId() + " execution " + claim.executionId()
                            + " but promoted " + promotedArtifacts);
        }

        int workerUpdated = workerRepository.releaseCapacity(claim.workerId());
        requireSingleRow(workerUpdated, "releaseCapacity", claim);

        return FinalizationResult.of(FinalizationOutcome.COMPLETED, claim);
    }

    private FinalizationResult doFinalizeFailure(
            ClaimedJob claim,
            String sanitizedError,
            boolean retryable,
            boolean timedOut
    ) {
        LockedContext locked = lockAndValidate(claim);
        if (locked == null) {
            return FinalizationResult.of(FinalizationOutcome.FENCED_OUT, claim);
        }

        Job job = locked.job();
        String terminalStatus = timedOut ? ExecutionStatus.TIMED_OUT.name() : ExecutionStatus.FAILED.name();
        int execUpdated = jobExecutionRepository.markFailedOrTimedOutFenced(
                claim.executionId(), claim.jobId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), terminalStatus, sanitizedError);
        requireSingleRow(execUpdated, "markFailedOrTimedOutFenced", claim);

        Instant dbNow = jobRepository.currentDatabaseTimestamp();
        boolean canRetry = retryable && job.getRetryCount() < job.getMaxRetries();

        FinalizationOutcome outcome;
        if (canRetry) {
            Instant nextRunAt = jobLeaseService.computeNextRetryAt(job, dbNow);
            int jobUpdated = jobRepository.markRetryScheduledFenced(
                    claim.jobId(), claim.executionId(), claim.workerId(),
                    claim.leaseEpoch(), claim.leaseToken(), nextRunAt);
            requireSingleRow(jobUpdated, "markRetryScheduledFenced", claim);

            outboxPublisher.enqueueDelayed(job.getId(), job.getPriority(), nextRunAt);
            outcome = timedOut
                    ? FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED
                    : FinalizationOutcome.FAILED_RETRY_SCHEDULED;
        } else {
            int jobUpdated = jobRepository.markDeadLetterFenced(
                    claim.jobId(), claim.executionId(), claim.workerId(),
                    claim.leaseEpoch(), claim.leaseToken());
            requireSingleRow(jobUpdated, "markDeadLetterFenced", claim);

            DeadLetterJob dlq = new DeadLetterJob();
            dlq.setJobId(job.getId());
            dlq.setLastExecutionId(claim.executionId());
            dlq.setJobSnapshot(JobLeaseService.buildRedactedJobSnapshot(job));
            dlq.setFailureReason(sanitizedError);
            dlq.setStackTrace(null);
            dlq.setTotalAttempts(claim.attemptNumber());
            dlq.setFailedAt(dbNow);
            deadLetterJobRepository.save(dlq);

            outcome = timedOut
                    ? FinalizationOutcome.TIMED_OUT_DEAD_LETTERED
                    : FinalizationOutcome.FAILED_DEAD_LETTERED;
        }

        int workerUpdated = workerRepository.releaseCapacity(claim.workerId());
        requireSingleRow(workerUpdated, "releaseCapacity", claim);

        return FinalizationResult.of(outcome, claim);
    }

    private LockedContext lockAndValidate(ClaimedJob claim) {
        // Global lock order: 1. jobs -> 2. workers -> 3. job_executions
        Job job = jobRepository.lockByIdForFinalization(claim.jobId()).orElse(null);
        if (job == null) {
            log.warn("Fenced out finalizing missing job {}", claim.jobId());
            return null;
        }

        Worker worker = workerRepository.lockById(claim.workerId()).orElse(null);
        if (worker == null) {
            log.warn("Fenced out finalizing job {} for missing worker {}", claim.jobId(), claim.workerId());
            return null;
        }

        JobExecution execution = jobExecutionRepository.lockByIdForUpdate(claim.executionId()).orElse(null);
        if (execution == null) {
            log.warn("Fenced out finalizing missing execution {} for job {}", claim.executionId(), claim.jobId());
            return null;
        }

        Boolean leaseValid = jobRepository.isLeaseCurrentlyValid(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken());

        if (!Boolean.TRUE.equals(leaseValid)
                || job.getStatus() != JobStatus.RUNNING
                || !claim.executionId().equals(job.getActiveExecutionId())
                || !claim.workerId().equals(job.getLeaseOwner())
                || job.getLeaseEpoch() != claim.leaseEpoch()
                || !claim.leaseToken().equals(job.getLeaseToken())
                || execution.getStatus() != ExecutionStatus.RUNNING
                || !claim.jobId().equals(execution.getJobId())
                || !claim.workerId().equals(execution.getWorkerId())
                || execution.getLeaseEpoch() != claim.leaseEpoch()
                || !claim.leaseToken().equals(execution.getLeaseToken())
                || worker.getActiveJobs() <= 0) {
            log.warn("Fenced out stale finalization for job {} execution {} worker {} epoch {}",
                    claim.jobId(), claim.executionId(), claim.workerId(), claim.leaseEpoch());
            return null;
        }

        return new LockedContext(job, worker, execution);
    }

    private static void requireSingleRow(int updated, String operation, ClaimedJob claim) {
        if (updated != 1) {
            throw new IllegalStateException(
                    "Expected " + operation + " to affect 1 row for job " + claim.jobId()
                            + " execution " + claim.executionId() + " but affected " + updated);
        }
    }

    private String serializeSummary(Map<String, Object> summary) {
        try {
            return objectMapper.writeValueAsString(summary == null ? Map.of() : summary);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize execution result summary", e);
        }
    }

    static String sanitizeErrorMessage(String rawMessage, boolean timedOut) {
        String fallback = timedOut ? "Job execution exceeded deadline" : "Job execution failed";
        if (rawMessage == null || rawMessage.isBlank()) {
            return fallback;
        }
        String redacted = LogRedactor.redact(rawMessage).trim();
        if (redacted.isEmpty()) {
            return fallback;
        }
        return redacted.length() > MAX_ERROR_MESSAGE_LENGTH
                ? redacted.substring(0, MAX_ERROR_MESSAGE_LENGTH)
                : redacted;
    }

    private record LockedContext(Job job, Worker worker, JobExecution execution) {}
}
