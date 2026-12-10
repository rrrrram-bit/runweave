package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobStatus;
import com.runweave.job.Job;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.*;

@Component
@Profile({"scheduler", "all"})
public class LeaseReaperService {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaperService.class);

    private final JobRepository jobRepository;
    private final JobLeaseService jobLeaseService;
    private final RedisQueueService redisQueueService;
    private final RunWeaveProperties properties;

    public LeaseReaperService(JobRepository jobRepository,
                              JobLeaseService jobLeaseService,
                              RedisQueueService redisQueueService,
                              RunWeaveProperties properties) {
        this.jobRepository = jobRepository;
        this.jobLeaseService = jobLeaseService;
        this.redisQueueService = redisQueueService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.reaper-interval-ms:15000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public void reapExpiredLeases() {
        int batchSize = properties.scheduler().effectiveReaperBatchSize();
        long nowEpochMs = Instant.now().toEpochMilli();

        Map<UUID, UUID> redisCandidateExecutions = new LinkedHashMap<>();
        try {
            List<String> expiredMembers = redisQueueService.findExpiredLeases(nowEpochMs, batchSize);
            for (String member : expiredMembers) {
                int sep = member.indexOf(':');
                if (sep > 0 && sep < member.length() - 1) {
                    try {
                        UUID jobId = UUID.fromString(member.substring(0, sep));
                        UUID execId = UUID.fromString(member.substring(sep + 1));
                        redisCandidateExecutions.putIfAbsent(jobId, execId);
                    } catch (IllegalArgumentException ignored) {
                        log.warn("Ignoring malformed Redis lease member: {}", member);
                    }
                }
            }
        } catch (Exception ex) {
            log.warn("Redis expired-lease scan failed; relying on PostgreSQL fallback scan: {}", ex.getMessage());
        }

        List<UUID> pgExpiredIds = jobRepository.findExpiredRunningJobIds(batchSize);
        Set<UUID> candidateJobIds = new LinkedHashSet<>(pgExpiredIds);
        for (UUID redisCandidate : redisCandidateExecutions.keySet()) {
            if (candidateJobIds.size() >= batchSize) {
                break;
            }
            candidateJobIds.add(redisCandidate);
        }

        for (UUID jobId : candidateJobIds) {
            processCandidate(jobId, redisCandidateExecutions.get(jobId));
        }
    }

    private void processCandidate(UUID jobId, UUID redisExecId) {
        Optional<Job> jobOpt = jobRepository.findById(jobId);
        if (jobOpt.isEmpty()) {
            removeRedisLeaseQuietly(jobId, redisExecId);
            return;
        }

        Job job = jobOpt.get();
        UUID activeExecId = job.getActiveExecutionId();
        if (job.getStatus() != JobStatus.RUNNING || activeExecId == null) {
            removeRedisLeaseQuietly(jobId, redisExecId);
            return;
        }

        JobLeaseService.ReclaimResult result = jobLeaseService.tryReclaimExpiredLease(
                job.getId(), activeExecId, job.getLeaseEpoch());

        switch (result.outcome()) {
            case STILL_VALID -> {
                if (result.authoritativeLeaseExpiresAt() != null) {
                    try {
                        redisQueueService.registerLease(
                                job.getId(), activeExecId, result.authoritativeLeaseExpiresAt().toEpochMilli());
                    } catch (Exception ex) {
                        log.warn("Failed to repair Redis lease for job {}: {}", jobId, ex.getMessage());
                    }
                }
                if (redisExecId != null && !redisExecId.equals(activeExecId)) {
                    removeRedisLeaseQuietly(jobId, redisExecId);
                }
            }
            case RECLAIMED_FOR_RETRY, MOVED_TO_DEAD_LETTER, NOT_FOUND_OR_CHANGED -> {
                removeRedisLeaseQuietly(jobId, activeExecId);
                if (redisExecId != null && !redisExecId.equals(activeExecId)) {
                    removeRedisLeaseQuietly(jobId, redisExecId);
                }
                if (result.outcome() == JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY) {
                    log.info("Reclaimed expired lease for job {} (execution={}) -> RETRY_SCHEDULED",
                            jobId, activeExecId);
                } else if (result.outcome() == JobLeaseService.ReclaimOutcome.MOVED_TO_DEAD_LETTER) {
                    log.warn("Reclaimed expired lease for job {} (execution={}) -> DEAD_LETTER",
                            jobId, activeExecId);
                }
            }
        }
    }

    private void removeRedisLeaseQuietly(UUID jobId, UUID execId) {
        if (execId == null) {
            return;
        }
        try {
            redisQueueService.removeLease(jobId, execId);
        } catch (Exception ex) {
            log.warn("Failed to remove Redis lease {}:{}: {}", jobId, execId, ex.getMessage());
        }
    }
}
