package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile({"scheduler", "all"})
public class DelayedJobPromoter {

    private final DelayedJobPromotionService promotionService;
    private final RunWeaveProperties properties;

    public DelayedJobPromoter(DelayedJobPromotionService promotionService,
                              RunWeaveProperties properties) {
        this.promotionService = promotionService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.promote-interval-ms:1000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public void promoteDueJobs() {
        int batchSize = properties.scheduler().effectivePromoteBatchSize();
        promotionService.promoteDueJobsBatch(batchSize);
    }
}
