package com.runweave.common.config;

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

import java.time.Duration;

/**
 * Configuration for RunWeave's restricted public {@code DEMO} role, rate limits,
 * resource/delay caps, and automated cleanup retention.
 */
@Validated
@ConfigurationProperties(prefix = "runweave.demo")
public record DemoProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("demo@runweave.local") @NotBlank String accountEmail,
        @DefaultValue("") String accountPassword,
        @DefaultValue("Public Demo Operator") @NotBlank String accountFullName,
        @DefaultValue("15") @Min(1) long jobCreateMaxRequests,
        @DefaultValue("60") @Min(1) long jobCreateWindowSeconds,
        @DefaultValue("5") @Min(1) long scheduleCreateMaxRequests,
        @DefaultValue("60") @Min(1) long scheduleCreateWindowSeconds,
        @DefaultValue("3") @Min(1) int maxActiveSchedules,
        @DefaultValue("3600") @Positive long maxScheduleDelaySeconds,
        @DefaultValue("60000") @Min(1000) @Max(3600000) long maxTimeoutMs,
        @DefaultValue("2") @Min(0) @Max(20) int maxRetries,
        @DefaultValue("1000") @Min(0) int maxDataSyncRecords,
        @DefaultValue("500") @Min(0) @Max(5000) int maxStepDelayMs,
        @DefaultValue("10") @Min(1) @Max(50) int maxReportSections,
        @DefaultValue("100") @Min(1) @Max(500) int maxReportTableRows,
        @DefaultValue("25000") @Min(500) @Max(250000) int maxReportTextChars,
        @DefaultValue("32768") @Min(1024) @Max(524288) int maxPayloadBytes,
        @DefaultValue("PT1H") @NotNull Duration dataRetention,
        @DefaultValue("PT1H") @NotNull Duration artifactReadyRetention
) {
    @ConstructorBinding
    public DemoProperties {
    }

    public static DemoProperties defaults() {
        return new DemoProperties(
                false,
                "demo@runweave.local",
                "",
                "Public Demo Operator",
                15L,
                60L,
                5L,
                60L,
                3,
                3600L,
                60_000L,
                2,
                1000,
                500,
                10,
                100,
                25_000,
                32_768,
                Duration.ofHours(1),
                Duration.ofHours(1)
        );
    }

    @AssertTrue(message = "runweave.demo.account-password must be at least 12 characters when runweave.demo.enabled is true")
    public boolean isDemoPasswordValidWhenEnabled() {
        return !enabled || (accountPassword != null && accountPassword.length() >= 12);
    }

    @AssertTrue(message = "runweave.demo.data-retention must be strictly positive")
    public boolean isDataRetentionPositive() {
        return dataRetention != null && !dataRetention.isNegative() && !dataRetention.isZero();
    }

    @AssertTrue(message = "runweave.demo.artifact-ready-retention must be strictly positive")
    public boolean isArtifactReadyRetentionPositive() {
        return artifactReadyRetention != null
                && !artifactReadyRetention.isNegative()
                && !artifactReadyRetention.isZero();
    }

    public RunWeaveProperties.RateLimitProperties.LimitPolicy effectiveJobCreateLimit() {
        return new RunWeaveProperties.RateLimitProperties.LimitPolicy(jobCreateMaxRequests, jobCreateWindowSeconds);
    }

    public RunWeaveProperties.RateLimitProperties.LimitPolicy effectiveScheduleCreateLimit() {
        return new RunWeaveProperties.RateLimitProperties.LimitPolicy(
                scheduleCreateMaxRequests, scheduleCreateWindowSeconds);
    }

    public Duration effectiveDataRetention() {
        if (!isDataRetentionPositive()) {
            throw new IllegalStateException("runweave.demo.data-retention must be strictly positive");
        }
        return dataRetention;
    }

    public Duration effectiveArtifactReadyRetention() {
        if (!isArtifactReadyRetentionPositive()) {
            throw new IllegalStateException("runweave.demo.artifact-ready-retention must be strictly positive");
        }
        return artifactReadyRetention;
    }
}
