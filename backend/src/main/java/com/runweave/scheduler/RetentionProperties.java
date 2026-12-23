package com.runweave.scheduler;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "runweave.retention")
public record RetentionProperties(
        @DefaultValue("P7D") @NotNull Duration publishedOutboxRetention,
        @DefaultValue("P30D") @NotNull Duration jobLogRetention,
        @DefaultValue("P7D") @NotNull Duration expiredRefreshTokenRetention,
        @DefaultValue("500") @Min(1) @Max(10000) int batchSize,
        @DefaultValue("10") @Min(1) @Max(1000) int maxBatchesPerRun,
        @DefaultValue("300000") @Positive long cleanupIntervalMs
) {

    @ConstructorBinding
    public RetentionProperties {
    }

    @AssertTrue(message = "runweave.retention.published-outbox-retention must be strictly positive")
    public boolean isPublishedOutboxRetentionPositive() {
        return isStrictlyPositive(publishedOutboxRetention);
    }

    @AssertTrue(message = "runweave.retention.job-log-retention must be strictly positive")
    public boolean isJobLogRetentionPositive() {
        return isStrictlyPositive(jobLogRetention);
    }

    @AssertTrue(message = "runweave.retention.expired-refresh-token-retention must be strictly positive")
    public boolean isExpiredRefreshTokenRetentionPositive() {
        return isStrictlyPositive(expiredRefreshTokenRetention);
    }

    public Duration effectivePublishedOutboxRetention() {
        if (!isPublishedOutboxRetentionPositive()) {
            throw new IllegalStateException("runweave.retention.published-outbox-retention must be strictly positive");
        }
        return publishedOutboxRetention;
    }

    public Duration effectiveJobLogRetention() {
        if (!isJobLogRetentionPositive()) {
            throw new IllegalStateException("runweave.retention.job-log-retention must be strictly positive");
        }
        return jobLogRetention;
    }

    public Duration effectiveExpiredRefreshTokenRetention() {
        if (!isExpiredRefreshTokenRetentionPositive()) {
            throw new IllegalStateException("runweave.retention.expired-refresh-token-retention must be strictly positive");
        }
        return expiredRefreshTokenRetention;
    }

    private static boolean isStrictlyPositive(Duration duration) {
        return duration != null && !duration.isNegative() && !duration.isZero();
    }
}
