package com.runweave.common.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "runweave")
public record RunWeaveProperties(
        @Valid @NotNull JwtProperties jwt,
        @Valid @NotNull WorkerProperties worker,
        @Valid @NotNull SchedulerProperties scheduler,
        @Valid @NotNull RetryProperties retry,
        @Valid @NotNull RateLimitProperties rateLimit
) {
    public record JwtProperties(
            @NotBlank(message = "RUNWEAVE_JWT_SECRET must be provided") String secret,
            @Positive long accessTokenExpirationSeconds,
            @Positive long refreshTokenExpirationSeconds
    ) {}

    public record WorkerProperties(
            @Min(1) int maxConcurrency,
            @Positive long pollIntervalMs,
            @Positive long heartbeatIntervalMs,
            @Positive long heartbeatTtlSeconds,
            @Positive long leaseRenewalIntervalMs,
            @Positive long leaseDurationMs
    ) {
        public long effectiveLeaseDurationMs() {
            return leaseDurationMs > 0 ? leaseDurationMs : 60_000L;
        }
    }

    public record SchedulerProperties(
            @Positive long promoteIntervalMs,
            @Positive long reaperIntervalMs,
            @Positive long reconcileIntervalMs,
            @Positive long leaderTtlMs,
            @Positive long outboxPollIntervalMs
    ) {
        public long effectiveOutboxPollIntervalMs() {
            return outboxPollIntervalMs > 0 ? outboxPollIntervalMs : 250L;
        }
    }

    public record RetryProperties(
            @Positive long maxDelayMs
    ) {}

    public record RateLimitProperties(
            boolean trustForwardedHeaders,
            @Valid @NotNull LimitPolicy register,
            @Valid @NotNull LimitPolicy login,
            @Valid @NotNull LimitPolicy refresh,
            @Valid @NotNull LimitPolicy jobCreate
    ) {
        public record LimitPolicy(
                @Min(1) long maxRequests,
                @Min(1) long windowSeconds
        ) {}
    }
}
