package com.runweave.common.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.util.List;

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
            @Positive long leaseDurationMs,
            @DefaultValue("30000") @Positive long shutdownGracePeriodMs,
            @DefaultValue("5000") @Positive long shutdownCleanupTimeoutMs,
            @DefaultValue("true") boolean wakeupEnabled
    ) {
        @ConstructorBinding
        public WorkerProperties {
        }

        public WorkerProperties(
                int maxConcurrency,
                long pollIntervalMs,
                long heartbeatIntervalMs,
                long heartbeatTtlSeconds,
                long leaseRenewalIntervalMs,
                long leaseDurationMs
        ) {
            this(maxConcurrency, pollIntervalMs, heartbeatIntervalMs, heartbeatTtlSeconds,
                    leaseRenewalIntervalMs, leaseDurationMs, 30_000L, 5_000L, true);
        }

        public WorkerProperties(
                int maxConcurrency,
                long pollIntervalMs,
                long heartbeatIntervalMs,
                long heartbeatTtlSeconds,
                long leaseRenewalIntervalMs,
                long leaseDurationMs,
                long shutdownGracePeriodMs,
                long shutdownCleanupTimeoutMs
        ) {
            this(maxConcurrency, pollIntervalMs, heartbeatIntervalMs, heartbeatTtlSeconds,
                    leaseRenewalIntervalMs, leaseDurationMs, shutdownGracePeriodMs, shutdownCleanupTimeoutMs, true);
        }

        public long effectivePollIntervalMs() {
            return pollIntervalMs > 0 ? pollIntervalMs : 250L;
        }

        public long effectiveLeaseDurationMs() {
            return leaseDurationMs > 0 ? leaseDurationMs : 60_000L;
        }

        public long effectiveLeaseRenewalIntervalMs() {
            return leaseRenewalIntervalMs > 0 ? leaseRenewalIntervalMs : 15_000L;
        }

        public long effectiveLeaseSafetyWindowMs() {
            return Math.max(1L, effectiveLeaseDurationMs() - effectiveLeaseRenewalIntervalMs());
        }

        public long effectiveShutdownGracePeriodMs() {
            return shutdownGracePeriodMs > 0 ? shutdownGracePeriodMs : 30_000L;
        }

        public long effectiveShutdownCleanupTimeoutMs() {
            return shutdownCleanupTimeoutMs > 0 ? shutdownCleanupTimeoutMs : 5_000L;
        }

        @AssertTrue(message = "runweave.worker.heartbeat-ttl-seconds * 1000 must be greater than runweave.worker.heartbeat-interval-ms")
        public boolean isHeartbeatTtlGreaterThanInterval() {
            return heartbeatTtlSeconds * 1000L > heartbeatIntervalMs;
        }

        @AssertTrue(message = "runweave.worker.lease-renewal-interval-ms must be at most one-third of runweave.worker.lease-duration-ms")
        public boolean isLeaseRenewalIntervalWithinOneThirdOfLeaseDuration() {
            return leaseRenewalIntervalMs * 3L <= effectiveLeaseDurationMs();
        }
    }

    public record SchedulerProperties(
            @Positive long promoteIntervalMs,
            @Positive long reaperIntervalMs,
            @Positive long reconcileIntervalMs,
            @Positive long leaderTtlMs,
            @Positive long outboxPollIntervalMs,
            @Min(1) int outboxBatchSize,
            @Min(1) int outboxClaimLockSeconds,
            @Min(1) int promoteBatchSize,
            @Min(1) int scheduleBatchSize,
            @Min(1) int reaperBatchSize
    ) {
        public long effectiveOutboxPollIntervalMs() {
            return outboxPollIntervalMs > 0 ? outboxPollIntervalMs : 250L;
        }

        public int effectiveOutboxBatchSize() {
            return outboxBatchSize > 0 ? outboxBatchSize : 10;
        }

        public int effectiveOutboxClaimLockSeconds() {
            return outboxClaimLockSeconds > 0 ? outboxClaimLockSeconds : 120;
        }

        public int effectivePromoteBatchSize() {
            return promoteBatchSize > 0 ? promoteBatchSize : 50;
        }

        public int effectiveScheduleBatchSize() {
            return scheduleBatchSize > 0 ? scheduleBatchSize : 50;
        }

        public int effectiveReaperBatchSize() {
            return reaperBatchSize > 0 ? reaperBatchSize : 50;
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
            @Valid @NotNull LimitPolicy jobCreate,
            @Valid @DefaultValue LimitPolicy scheduleCreate,
            @DefaultValue List<String> trustedProxyCidrs
    ) {
        public static final List<String> DEFAULT_TRUSTED_PROXY_CIDRS = List.of(
                "127.0.0.0/8",
                "10.0.0.0/8",
                "172.16.0.0/12",
                "192.168.0.0/16",
                "::1/128",
                "fc00::/7"
        );

        @ConstructorBinding
        public RateLimitProperties {
            trustedProxyCidrs = trustedProxyCidrs != null ? List.copyOf(trustedProxyCidrs) : null;
        }

        public RateLimitProperties(
                boolean trustForwardedHeaders,
                LimitPolicy register,
                LimitPolicy login,
                LimitPolicy refresh,
                LimitPolicy jobCreate
        ) {
            this(trustForwardedHeaders, register, login, refresh, jobCreate, new LimitPolicy(30, 60), null);
        }

        public RateLimitProperties(
                boolean trustForwardedHeaders,
                LimitPolicy register,
                LimitPolicy login,
                LimitPolicy refresh,
                LimitPolicy jobCreate,
                LimitPolicy scheduleCreate
        ) {
            this(trustForwardedHeaders, register, login, refresh, jobCreate, scheduleCreate, null);
        }

        public LimitPolicy effectiveScheduleCreate() {
            return scheduleCreate != null ? scheduleCreate : new LimitPolicy(30, 60);
        }

        public List<String> effectiveTrustedProxyCidrs() {
            return trustedProxyCidrs != null ? trustedProxyCidrs : DEFAULT_TRUSTED_PROXY_CIDRS;
        }

        public record LimitPolicy(
                @Min(1) long maxRequests,
                @Min(1) long windowSeconds
        ) {}
    }
}
