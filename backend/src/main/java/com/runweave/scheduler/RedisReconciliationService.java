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
import java.util.List;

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
}
