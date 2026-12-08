package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.job.RedisQueueService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
@Profile({"scheduler", "all"})
public class DelayedJobPromoter {

    private static final Logger log = LoggerFactory.getLogger(DelayedJobPromoter.class);

    private final DelayedJobPromotionService promotionService;
    private final RedisQueueService redisQueueService;
    private final RunWeaveProperties properties;

    public DelayedJobPromoter(DelayedJobPromotionService promotionService,
                              RedisQueueService redisQueueService,
                              RunWeaveProperties properties) {
        this.promotionService = promotionService;
        this.redisQueueService = redisQueueService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.promote-interval-ms:1000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public void promoteDueJobs() {
        int batchSize = properties.scheduler().effectivePromoteBatchSize();
        try {
            redisQueueService.popDueDelayed(Instant.now().toEpochMilli(), batchSize);
        } catch (Exception ex) {
            log.warn("Redis delayed-queue pop failed; falling back to PostgreSQL promotion scan: {}", ex.getMessage());
        }
        promotionService.promoteDueJobsBatch(batchSize);
    }
}
