package com.runweave.artifact;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.nio.file.Path;
import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "runweave.artifacts")
public record ArtifactStorageProperties(
        @DefaultValue("/var/lib/runweave/artifacts") @NotBlank String storageDir,
        @DefaultValue("PT1H") @NotNull Duration stagedRetention,
        @DefaultValue("PT24H") @NotNull Duration orphanRetention,
        @DefaultValue("P30D") @NotNull Duration readyRetention,
        @DefaultValue("PT5M") @NotNull Duration deletingRecoveryTimeout,
        @DefaultValue("300000") @Positive long cleanupIntervalMs,
        @DefaultValue("100") @Min(1) @Max(10000) int cleanupBatchSize
) {
    public static final Duration DEFAULT_ORPHAN_RETENTION = Duration.ofHours(24);
    public static final Duration DEFAULT_READY_RETENTION = Duration.ofDays(30);
    public static final Duration DEFAULT_DELETING_RECOVERY_TIMEOUT = Duration.ofMinutes(5);
    public static final int DEFAULT_CLEANUP_BATCH_SIZE = 100;

    @ConstructorBinding
    public ArtifactStorageProperties {
    }

    public ArtifactStorageProperties(String storageDir, Duration stagedRetention, long cleanupIntervalMs) {
        this(storageDir, stagedRetention, DEFAULT_ORPHAN_RETENTION, DEFAULT_READY_RETENTION,
                DEFAULT_DELETING_RECOVERY_TIMEOUT, cleanupIntervalMs, DEFAULT_CLEANUP_BATCH_SIZE);
    }

    public ArtifactStorageProperties(String storageDir, Duration stagedRetention, Duration orphanRetention,
                                     long cleanupIntervalMs) {
        this(storageDir, stagedRetention, orphanRetention, DEFAULT_READY_RETENTION,
                DEFAULT_DELETING_RECOVERY_TIMEOUT, cleanupIntervalMs, DEFAULT_CLEANUP_BATCH_SIZE);
    }

    public ArtifactStorageProperties(String storageDir, Duration stagedRetention, Duration orphanRetention,
                                     Duration readyRetention, long cleanupIntervalMs, int cleanupBatchSize) {
        this(storageDir, stagedRetention, orphanRetention, readyRetention,
                DEFAULT_DELETING_RECOVERY_TIMEOUT, cleanupIntervalMs, cleanupBatchSize);
    }

    @AssertTrue(message = "runweave.artifacts.staged-retention must be strictly positive")
    public boolean isStagedRetentionPositive() {
        return stagedRetention != null && !stagedRetention.isNegative() && !stagedRetention.isZero();
    }

    @AssertTrue(message = "runweave.artifacts.orphan-retention must be strictly positive")
    public boolean isOrphanRetentionPositive() {
        return orphanRetention != null && !orphanRetention.isNegative() && !orphanRetention.isZero();
    }

    @AssertTrue(message = "runweave.artifacts.ready-retention must be strictly positive")
    public boolean isReadyRetentionPositive() {
        return readyRetention != null && !readyRetention.isNegative() && !readyRetention.isZero();
    }

    @AssertTrue(message = "runweave.artifacts.deleting-recovery-timeout must be strictly positive")
    public boolean isDeletingRecoveryTimeoutPositive() {
        return deletingRecoveryTimeout != null
                && !deletingRecoveryTimeout.isNegative()
                && !deletingRecoveryTimeout.isZero();
    }

    public Path resolvedStorageDir() {
        if (storageDir == null || storageDir.isBlank()) {
            throw new IllegalStateException("runweave.artifacts.storage-dir must not be blank");
        }
        return Path.of(storageDir).toAbsolutePath().normalize();
    }

    public Duration effectiveStagedRetention() {
        if (!isStagedRetentionPositive()) {
            throw new IllegalStateException("runweave.artifacts.staged-retention must be strictly positive");
        }
        return stagedRetention;
    }

    public Duration effectiveOrphanRetention() {
        if (!isOrphanRetentionPositive()) {
            throw new IllegalStateException("runweave.artifacts.orphan-retention must be strictly positive");
        }
        return orphanRetention;
    }

    public Duration effectiveReadyRetention() {
        if (!isReadyRetentionPositive()) {
            throw new IllegalStateException("runweave.artifacts.ready-retention must be strictly positive");
        }
        return readyRetention;
    }

    public Duration effectiveDeletingRecoveryTimeout() {
        if (!isDeletingRecoveryTimeoutPositive()) {
            throw new IllegalStateException("runweave.artifacts.deleting-recovery-timeout must be strictly positive");
        }
        return deletingRecoveryTimeout;
    }

    public int effectiveCleanupBatchSize() {
        if (cleanupBatchSize < 1 || cleanupBatchSize > 10000) {
            throw new IllegalStateException("runweave.artifacts.cleanup-batch-size must be between 1 and 10000");
        }
        return cleanupBatchSize;
    }
}
