package com.runweave.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.*;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ConflictException;
import com.runweave.common.exception.ForbiddenException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.common.security.SsrfValidator;
import com.runweave.outbox.OutboxPublisher;
import com.runweave.worker.handler.JobPayloadSupport;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

@Service
public class JobService {

    private static final Set<String> ALLOWED_JOB_SORT_FIELDS = Set.of(
            "createdAt", "updatedAt", "name", "priority", "status", "scheduledAt", "nextRunAt", "jobType"
    );

    private final JobRepository jobRepository;
    private final JobExecutionRepository executionRepository;
    private final JobLogRepository logRepository;
    private final OutboxPublisher outboxPublisher;
    private final SsrfValidator ssrfValidator;
    private final ObjectMapper canonicalMapper;
    private final DemoPolicyEnforcer demoPolicyEnforcer;

    public JobService(JobRepository jobRepository,
                      JobExecutionRepository executionRepository,
                      JobLogRepository logRepository,
                      OutboxPublisher outboxPublisher,
                      SsrfValidator ssrfValidator,
                      ObjectMapper objectMapper) {
        this(jobRepository, executionRepository, logRepository, outboxPublisher,
                ssrfValidator, objectMapper, DemoPolicyEnforcer.defaults());
    }

    @org.springframework.beans.factory.annotation.Autowired
    public JobService(JobRepository jobRepository,
                      JobExecutionRepository executionRepository,
                      JobLogRepository logRepository,
                      OutboxPublisher outboxPublisher,
                      SsrfValidator ssrfValidator,
                      ObjectMapper objectMapper,
                      DemoPolicyEnforcer demoPolicyEnforcer) {
        this.jobRepository = jobRepository;
        this.executionRepository = executionRepository;
        this.logRepository = logRepository;
        this.outboxPublisher = outboxPublisher;
        this.ssrfValidator = ssrfValidator;
        this.canonicalMapper = objectMapper.copy().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
        this.demoPolicyEnforcer = Objects.requireNonNull(demoPolicyEnforcer, "demoPolicyEnforcer must not be null");
    }

    public record CreateJobResult(JobDtos.JobResponse job, boolean created) {}

    @Transactional
    public CreateJobResult createJob(AuthenticatedUser user,
                                     JobDtos.CreateJobRequest req,
                                     String idempotencyKey) {
        ScheduleType scheduleType = req.scheduleType() != null ? req.scheduleType() : ScheduleType.IMMEDIATE;
        if (scheduleType == ScheduleType.RECURRING) {
            throw new BadRequestException("Use /api/v1/schedules to create recurring cron jobs");
        }
        if (req.name().indexOf('\0') >= 0) {
            throw new BadRequestException("Job name must not contain null bytes");
        }
        Instant now = Instant.now();
        if (scheduleType == ScheduleType.DELAYED) {
            if (req.scheduledAt() == null || !req.scheduledAt().isAfter(now)) {
                throw new BadRequestException("scheduledAt must be in the future for DELAYED jobs");
            }
            if (req.scheduledAt().isAfter(now.plus(3650, ChronoUnit.DAYS))) {
                throw new BadRequestException("scheduledAt must not be more than 10 years in the future");
            }
        }

        Map<String, Object> validatedPayload = JobPayloadSupport.validateSubmissionPayload(req.payload(), canonicalMapper);
        JobPayloadSupport.validateJobTypePayload(req.jobType(), validatedPayload, ssrfValidator);
        DemoPolicyEnforcer.EffectiveExecutionCaps executionCaps = demoPolicyEnforcer.enforceJobPolicy(
                user,
                req.jobType(),
                scheduleType,
                req.scheduledAt(),
                req.timeoutMs(),
                req.maxRetries(),
                validatedPayload,
                canonicalMapper,
                now
        );

        String normalizedKey = (idempotencyKey != null && !idempotencyKey.isBlank()) ? idempotencyKey.trim() : null;
        if (normalizedKey != null && normalizedKey.indexOf('\0') >= 0) {
            throw new BadRequestException("Idempotency-Key must not contain null bytes");
        }
        if (normalizedKey != null && normalizedKey.length() > 128) {
            throw new BadRequestException("Idempotency-Key must not exceed 128 characters");
        }

        String requestHash = normalizedKey != null ? computeRequestHash(req) : null;
        if (normalizedKey != null) {
            Optional<Job> existing = jobRepository.findByCreatedByAndIdempotencyKey(user.id(), normalizedKey);
            if (existing.isPresent()) {
                Job ex = existing.get();
                if (!Objects.equals(ex.getIdempotencyRequestHash(), requestHash)) {
                    throw new ConflictException("Idempotency-Key was previously used with a different request payload");
                }
                return new CreateJobResult(JobDtos.JobResponse.from(ex, user), false);
            }
        }

        JobPriority priority = req.priority() != null ? req.priority() : JobPriority.NORMAL;
        Job job = new Job();
        job.setCreatedBy(user.id());
        job.setName(req.name().trim());
        job.setJobType(req.jobType());
        job.setPriority(priority);
        job.setScheduleType(scheduleType);
        job.setScheduledAt(req.scheduledAt());
        job.setMaxRetries(executionCaps.maxRetries());
        job.setInitialBackoffMs(req.initialBackoffMs() != null ? req.initialBackoffMs() : 5000L);
        job.setBackoffMultiplier(req.backoffMultiplier() != null ? req.backoffMultiplier() : 2.0);
        job.setTimeoutMs(executionCaps.timeoutMs());
        job.setPayload(new LinkedHashMap<>(validatedPayload));
        job.setIdempotencyKey(normalizedKey);
        job.setIdempotencyRequestHash(requestHash);

        if (scheduleType == ScheduleType.IMMEDIATE) {
            job.setStatus(JobStatus.QUEUED);
            job = jobRepository.saveAndFlush(job);
            outboxPublisher.enqueueReady(job.getId(), priority, "JOB_ENQUEUE_READY");
        } else {
            job.setStatus(JobStatus.PENDING);
            job.setNextRunAt(req.scheduledAt());
            job = jobRepository.saveAndFlush(job);
            outboxPublisher.enqueueDelayed(job.getId(), priority, req.scheduledAt());
        }

        return new CreateJobResult(JobDtos.JobResponse.from(job, user), true);
    }

    @Transactional(readOnly = true)
    public CreateJobResult resolveIdempotencyConflict(
            AuthenticatedUser user,
            JobDtos.CreateJobRequest req,
            String idempotencyKey
    ) {
        String normalizedKey = (idempotencyKey != null && !idempotencyKey.isBlank()) ? idempotencyKey.trim() : null;
        if (normalizedKey == null) {
            throw new ConflictException("Job creation conflicted with existing resource state");
        }
        String requestHash = computeRequestHash(req);
        Job existing = jobRepository.findByCreatedByAndIdempotencyKey(user.id(), normalizedKey)
                .orElseThrow(() -> new ConflictException("Job creation conflicted with existing resource state"));
        if (!Objects.equals(existing.getIdempotencyRequestHash(), requestHash)) {
            throw new ConflictException("Idempotency-Key was previously used with a different request payload");
        }
        return new CreateJobResult(JobDtos.JobResponse.from(existing, user), false);
    }

    @Transactional(readOnly = true)
    public Page<JobDtos.JobResponse> listJobs(AuthenticatedUser user,
                                              UUID filterUserId,
                                              JobStatus status,
                                              JobPriority priority,
                                              JobType jobType,
                                              Pageable pageable) {
        validateSort(pageable);
        UUID ownerFilter = user.isAdmin() ? filterUserId : user.id();
        return jobRepository.searchJobs(ownerFilter, status, priority, jobType, pageable)
                .map(job -> JobDtos.JobResponse.from(job, user));
    }

    private static void validateSort(Pageable pageable) {
        if (pageable == null || pageable.getSort().isUnsorted()) {
            return;
        }
        pageable.getSort().forEach(order -> {
            if (!ALLOWED_JOB_SORT_FIELDS.contains(order.getProperty())) {
                throw new BadRequestException("invalid-sort", "Invalid sort property: " + order.getProperty());
            }
            if (order.isIgnoreCase() || order.getNullHandling() != Sort.NullHandling.NATIVE) {
                throw new BadRequestException("invalid-sort", "Unsupported sort modifier for property: " + order.getProperty());
            }
        });
    }

    @Transactional(readOnly = true)
    public JobDtos.JobResponse getJob(AuthenticatedUser user, UUID jobId) {
        Job job = getOwnedJob(user, jobId);
        return JobDtos.JobResponse.from(job, user);
    }

    @Transactional(readOnly = true)
    public JobDtos.AdminJobResponse getAdminJob(UUID jobId) {
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found"));
        return JobDtos.AdminJobResponse.from(job);
    }

    @Transactional
    public JobDtos.JobResponse cancelJob(AuthenticatedUser user, UUID jobId) {
        Job job = getOwnedJob(user, jobId);
        if (job.getStatus() != JobStatus.PENDING
                && job.getStatus() != JobStatus.QUEUED
                && job.getStatus() != JobStatus.RETRY_SCHEDULED) {
            throw new ConflictException("Cannot cancel job in status: " + job.getStatus());
        }
        job.setStatus(JobStatus.CANCELLED);
        job.setNextRunAt(null);
        job.setUpdatedAt(Instant.now());
        job = jobRepository.save(job);
        return JobDtos.JobResponse.from(job, user);
    }

    @Transactional(readOnly = true)
    public JobDtos.JobExecutionsPage getExecutions(AuthenticatedUser user, UUID jobId, int page, int size) {
        if (page < 0) {
            throw new BadRequestException("invalid-pagination", "page must be greater than or equal to 0");
        }
        if (size < 1 || size > 100) {
            throw new BadRequestException("invalid-pagination", "size must be between 1 and 100");
        }
        Job job = getOwnedJob(user, jobId);
        Page<JobExecution> result = executionRepository.findByJobIdOrderByAttemptNumberDesc(
                jobId, PageRequest.of(page, size));
        List<JobDtos.JobExecutionResponse> executions = result.getContent()
                .stream()
                .map(ex -> JobDtos.JobExecutionResponse.from(ex, job, user))
                .toList();
        return new JobDtos.JobExecutionsPage(
                executions,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.hasNext()
        );
    }

    @Transactional(readOnly = true)
    public JobDtos.JobLogsPage getLogs(AuthenticatedUser user, UUID executionId, long afterId, int limit) {
        if (afterId < 0) {
            throw new BadRequestException("invalid-pagination", "afterId must be greater than or equal to 0");
        }
        if (limit < 1 || limit > 500) {
            throw new BadRequestException("invalid-pagination", "limit must be between 1 and 500");
        }
        JobExecution execution = executionRepository.findById(executionId)
                .orElseThrow(() -> new ResourceNotFoundException("Execution not found"));
        Job job = getOwnedJob(user, execution.getJobId());

        List<JobDtos.JobLogEntry> entries = logRepository
                .findByExecutionIdAndIdGreaterThanOrderByIdAsc(executionId, afterId, PageRequest.of(0, limit))
                .stream()
                .map(entry -> JobDtos.JobLogEntry.from(entry, job, user))
                .toList();
        Long nextCursor = entries.isEmpty() ? afterId : entries.getLast().id();
        return new JobDtos.JobLogsPage(executionId, entries, nextCursor);
    }

    private Job getOwnedJob(AuthenticatedUser user, UUID jobId) {
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found"));
        if (!user.isAdmin() && !job.getCreatedBy().equals(user.id())) {
            throw new ForbiddenException("You do not have permission to access this job");
        }
        return job;
    }

    private String computeRequestHash(JobDtos.CreateJobRequest req) {
        try {
            String json = canonicalMapper.writeValueAsString(req);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(json.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed to compute idempotency request hash", e);
        }
    }
}
