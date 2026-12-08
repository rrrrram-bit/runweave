package com.runweave.scheduler;

import com.runweave.common.domain.JobStatus;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Service
@Profile({"scheduler", "all"})
public class DelayedJobPromotionService {

    private static final Logger log = LoggerFactory.getLogger(DelayedJobPromotionService.class);

    private final JobRepository jobRepository;
    private final OutboxPublisher outboxPublisher;

    public DelayedJobPromotionService(JobRepository jobRepository, OutboxPublisher outboxPublisher) {
        this.jobRepository = jobRepository;
        this.outboxPublisher = outboxPublisher;
    }

    @Transactional
    public int promoteDueJobsBatch(int batchSize) {
        List<Job> dueJobs = jobRepository.findDueDelayedOrRetryJobs(batchSize);
        if (dueJobs.isEmpty()) {
            return 0;
        }

        Instant now = Instant.now();
        for (Job job : dueJobs) {
            job.setStatus(JobStatus.QUEUED);
            job.setNextRunAt(null);
            job.setUpdatedAt(now);
            jobRepository.save(job);
            outboxPublisher.enqueueReady(job.getId(), job.getPriority(), "JOB_ENQUEUE_READY");
        }

        log.debug("Promoted {} delayed/retry job(s) to QUEUED", dueJobs.size());
        return dueJobs.size();
    }
}
