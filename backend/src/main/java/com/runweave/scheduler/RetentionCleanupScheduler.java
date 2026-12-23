package com.runweave.scheduler;

import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile({"scheduler", "all"})
public class RetentionCleanupScheduler {

    private final RetentionCleanupService retentionCleanupService;

    public RetentionCleanupScheduler(RetentionCleanupService retentionCleanupService) {
        this.retentionCleanupService = retentionCleanupService;
    }

    @Scheduled(fixedDelayString = "${runweave.retention.cleanup-interval-ms:300000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:60000}")
    public void cleanupExpiredData() {
        retentionCleanupService.runCleanup();
    }
}
