package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Component
@Profile({"scheduler", "all"})
public class RedisReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(RedisReconciliationService.class);

    private final JobRepository jobRepository;
    private final RedisQueueService redisQueueService;
    private final RunWeaveProperties properties;

    public RedisReconciliationService(JobRepository jobRepository,
                                      RedisQueueService redisQueueService,
                                      RunWeaveProperties properties) {
        this.jobRepository = jobRepository;
        this.redisQueueService = redisQueueService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.reconcile-interval-ms:30000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public int reconcileStaleQueuedJobs() {
        int batchSize = properties.scheduler().effectiveReconcileBatchSize();
        int staleSeconds = properties.scheduler().effectiveReconcileStaleSeconds();
        Instant staleCutoff = Instant.now().minusSeconds(staleSeconds);

        pruneStaleRedisEntries(batchSize);

        List<Job> staleJobs = jobRepository.findStaleQueuedJobsForReconciliation(staleCutoff, batchSize);
        if (staleJobs.isEmpty()) {
            return 0;
        }

        int restored = 0;
        for (Job job : staleJobs) {
            try {
                if (redisQueueService.atomicEnqueueReady(job.getId(), job.getPriority())) {
                    restored++;
                }
            } catch (Exception ex) {
                log.warn("Redis reconciliation aborted due to Redis error (restored={}): {}", restored, ex.getMessage());
                break;
            }
        }

        if (restored > 0) {
            log.info("Reconciled {} stale QUEUED job(s) back into Redis", restored);
        }
        return restored;
    }

    int pruneStaleRedisEntries(int batchSize) {
        int pruned = 0;
        try {
            Set<UUID> queuedCandidates = redisQueueService.sampleQueuedIds(batchSize);
            if (queuedCandidates != null && !queuedCandidates.isEmpty()) {
                Set<UUID> stillQueued = new HashSet<>(jobRepository.findQueuedUnclaimedIds(queuedCandidates));
                for (UUID candidate : queuedCandidates) {
                    if (!stillQueued.contains(candidate) && redisQueueService.removeQueued(candidate)) {
                        pruned++;
                    }
                }
            }

            Set<UUID> delayedCandidates = redisQueueService.sampleDelayedIds(batchSize);
            if (delayedCandidates != null && !delayedCandidates.isEmpty()) {
                Set<UUID> stillDelayed = new HashSet<>(jobRepository.findDelayedOrRetryIds(delayedCandidates));
                for (UUID candidate : delayedCandidates) {
                    if (!stillDelayed.contains(candidate) && redisQueueService.removeDelayed(candidate)) {
                        pruned++;
                    }
                }
            }

            if (pruned > 0) {
                log.info("Pruned {} stale Redis queue/delayed entry(ies)", pruned);
            }
        } catch (Exception ex) {
            log.warn("Redis stale-entry pruning aborted due to error (pruned={}): {}", pruned, ex.getMessage());
        }
        return pruned;
    }
}
