package com.runweave.dlq;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ConflictException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxPublisher;
import org.springframework.context.annotation.Profile;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Service
@Profile({"api", "all"})
public class DlqService {

    private static final String REPLAY_EVENT_TYPE = "JOB_REPLAY_ENQUEUE";

    private final DeadLetterJobRepository deadLetterJobRepository;
    private final JobRepository jobRepository;
    private final OutboxPublisher outboxPublisher;

    public DlqService(DeadLetterJobRepository deadLetterJobRepository,
                      JobRepository jobRepository,
                      OutboxPublisher outboxPublisher) {
        this.deadLetterJobRepository = Objects.requireNonNull(deadLetterJobRepository, "deadLetterJobRepository must not be null");
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.outboxPublisher = Objects.requireNonNull(outboxPublisher, "outboxPublisher must not be null");
    }

    @Transactional(readOnly = true)
    public DlqDtos.DlqPage listEntries(boolean unresolvedOnly, int page, int size) {
        if (page < 0) {
            throw new BadRequestException("invalid-pagination", "page must be greater than or equal to 0");
        }
        if (size < 1 || size > 100) {
            throw new BadRequestException("invalid-pagination", "size must be between 1 and 100");
        }

        PageRequest pageable = PageRequest.of(page, size);
        Page<DeadLetterJob> result = unresolvedOnly
                ? deadLetterJobRepository.findByReprocessedAtIsNullOrderByFailedAtDescIdAsc(pageable)
                : deadLetterJobRepository.findAllByOrderByFailedAtDescIdAsc(pageable);

        List<DlqDtos.DlqEntryResponse> entries = result.getContent()
                .stream()
                .map(DlqDtos.DlqEntryResponse::from)
                .toList();

        return new DlqDtos.DlqPage(
                entries,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.hasNext()
        );
    }

    @Transactional(readOnly = true)
    public DlqDtos.DlqEntryResponse getEntry(UUID dlqId) {
        DeadLetterJob entry = deadLetterJobRepository.findById(dlqId)
                .orElseThrow(() -> new ResourceNotFoundException("Dead-letter job not found"));
        return DlqDtos.DlqEntryResponse.from(entry);
    }

    @Transactional
    public DlqDtos.DlqReplayResponse replay(UUID dlqId, AuthenticatedUser admin) {
        Objects.requireNonNull(admin, "admin must not be null");

        // 1. Read DLQ entry without locking to discover jobId
        DeadLetterJob dlqRef = deadLetterJobRepository.findById(dlqId)
                .orElseThrow(() -> new ResourceNotFoundException("Dead-letter job not found"));

        // 2. Lock jobs first (global lock order: jobs -> workers -> job_executions / dead_letter_jobs)
        Job job = jobRepository.lockByIdForFinalization(dlqRef.getJobId())
                .orElseThrow(() -> new ResourceNotFoundException("Job not found for dead-letter entry"));

        // 3. Lock dead_letter_jobs second
        DeadLetterJob dlq = deadLetterJobRepository.lockByIdForUpdate(dlqId)
                .orElseThrow(() -> new ResourceNotFoundException("Dead-letter job not found"));

        // 4. Revalidate locked state
        if (dlq.getReprocessedAt() != null) {
            throw new ConflictException("Dead-letter entry has already been reprocessed");
        }
        if (job.getStatus() != JobStatus.DEAD_LETTER) {
            throw new ConflictException("Job must be in DEAD_LETTER status to replay");
        }
        if (job.getActiveExecutionId() != null
                || job.getLeaseOwner() != null
                || job.getLeaseToken() != null
                || job.getLeaseExpiresAt() != null) {
            throw new ConflictException("Job still has active execution or lease state");
        }

        // 5. Perform conditional updates and capture DB reprocessed_at timestamp
        Instant reprocessedAt = deadLetterJobRepository.markReprocessed(dlqId, admin.id())
                .orElseThrow(() -> new ConflictException("Dead-letter entry was already reprocessed"));

        int jobUpdated = jobRepository.markReplayedFromDlq(job.getId());
        if (jobUpdated != 1) {
            throw new ConflictException("Job is no longer eligible for DLQ replay");
        }

        // 6. Enqueue outbox event in the same transaction
        outboxPublisher.enqueueReady(job.getId(), job.getPriority(), REPLAY_EVENT_TYPE);

        return new DlqDtos.DlqReplayResponse(
                dlqId,
                job.getId(),
                JobStatus.QUEUED,
                reprocessedAt,
                admin.id()
        );
    }
}
