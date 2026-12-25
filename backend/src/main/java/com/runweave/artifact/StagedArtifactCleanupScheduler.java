package com.runweave.artifact;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile({"worker", "all"})
public class StagedArtifactCleanupScheduler {

    private static final Logger log = LoggerFactory.getLogger(StagedArtifactCleanupScheduler.class);

    private final ArtifactService artifactService;

    public StagedArtifactCleanupScheduler(ArtifactService artifactService) {
        this.artifactService = artifactService;
    }

    @Scheduled(fixedDelayString = "${runweave.artifacts.cleanup-interval-ms:300000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:60000}")
    public void cleanupAbandonedStagedArtifacts() {
        try {
            int recovered = artifactService.recoverDeletingArtifacts();
            if (recovered > 0) {
                log.info("Recovered {} stale/failed DELETING artifact(s)", recovered);
            }
        } catch (Exception ex) {
            log.warn("DELETING artifact recovery failed: {}", ex.getMessage());
        }

        try {
            int cleaned = artifactService.cleanupAbandonedStagedArtifacts();
            if (cleaned > 0) {
                log.info("Cleaned up {} abandoned STAGED artifact(s)", cleaned);
            }
        } catch (Exception ex) {
            log.warn("Abandoned STAGED artifact cleanup failed: {}", ex.getMessage());
        }

        try {
            int expiredReady = artifactService.cleanupExpiredReadyArtifacts();
            if (expiredReady > 0) {
                log.info("Cleaned up {} expired READY artifact(s)", expiredReady);
            }
        } catch (Exception ex) {
            log.warn("Expired READY artifact cleanup failed: {}", ex.getMessage());
        }

        try {
            int expiredDemoReady = artifactService.cleanupExpiredDemoReadyArtifacts();
            if (expiredDemoReady > 0) {
                log.info("Cleaned up {} expired demo READY artifact(s)", expiredDemoReady);
            }
        } catch (Exception ex) {
            log.warn("Expired demo READY artifact cleanup failed: {}", ex.getMessage());
        }

        try {
            int orphans = artifactService.cleanupOrphanFiles();
            if (orphans > 0) {
                log.info("Cleaned up {} orphan artifact file(s)", orphans);
            }
        } catch (Exception ex) {
            log.warn("Orphan artifact file cleanup failed: {}", ex.getMessage());
        }
    }
}
