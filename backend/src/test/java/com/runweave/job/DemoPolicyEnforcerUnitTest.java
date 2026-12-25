package com.runweave.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.config.DemoProperties;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ForbiddenException;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.support.CronExpression;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DemoPolicyEnforcerUnitTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final DemoPolicyEnforcer enforcer = DemoPolicyEnforcer.defaults();
    private final AuthenticatedUser demoUser = new AuthenticatedUser(UUID.randomUUID(), "demo@runweave.local", Role.DEMO);
    private final AuthenticatedUser standardUser = new AuthenticatedUser(UUID.randomUUID(), "user@runweave.local", Role.USER);

    @Test
    void demoPropertiesRequireStrongPasswordWhenEnabledAndPositiveRetentions() {
        DemoProperties enabledShortPw = new DemoProperties(
                true, "demo@runweave.local", "short", "Demo",
                15, 60, 5, 60, 3, 3600, 60_000, 2, 1000, 500, 10, 100, 25_000, 32_768,
                Duration.ofHours(1), Duration.ofHours(1)
        );
        assertThat(enabledShortPw.isDemoPasswordValidWhenEnabled()).isFalse();

        DemoProperties zeroRetention = new DemoProperties(
                false, "demo@runweave.local", "", "Demo",
                15, 60, 5, 60, 3, 3600, 60_000, 2, 1000, 500, 10, 100, 25_000, 32_768,
                Duration.ZERO, Duration.ofHours(1)
        );
        assertThat(zeroRetention.isDataRetentionPositive()).isFalse();
        assertThatThrownBy(zeroRetention::effectiveDataRetention).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsHttpWebhookForDemoUsersWhileAllowingBoundedDataSyncAndReportDefaults() {
        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser,
                JobType.HTTP_WEBHOOK,
                ScheduleType.IMMEDIATE,
                null,
                null,
                null,
                Map.of("url", "https://example.com/hook"),
                mapper,
                Instant.now()
        )).isInstanceOf(ForbiddenException.class);

        DemoPolicyEnforcer.EffectiveExecutionCaps caps = enforcer.enforceJobPolicy(
                demoUser,
                JobType.DATA_SYNC,
                ScheduleType.IMMEDIATE,
                null,
                null,
                null,
                Map.of("source", "demo-src", "destination", "demo-dst", "recordCount", 500, "simulateStepDelayMs", 100),
                mapper,
                Instant.now()
        );
        assertThat(caps.timeoutMs()).isEqualTo(60_000L);
        assertThat(caps.maxRetries()).isEqualTo(2);

        // Standard user retains 300s default timeout & 3 default retries and can request higher limits
        DemoPolicyEnforcer.EffectiveExecutionCaps userCaps = enforcer.enforceJobPolicy(
                standardUser,
                JobType.DATA_SYNC,
                ScheduleType.IMMEDIATE,
                null,
                null,
                null,
                Map.of("recordCount", 100_000),
                mapper,
                Instant.now()
        );
        assertThat(userCaps.timeoutMs()).isEqualTo(300_000L);
        assertThat(userCaps.maxRetries()).isEqualTo(3);
    }

    @Test
    void rejectsOversizedDataSyncDelayTimeoutRetriesAndReportForDemoUsers() {
        Instant now = Instant.now();
        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.DATA_SYNC, ScheduleType.IMMEDIATE, null, null, null,
                Map.of("source", "s", "destination", "d", "recordCount", 1001), mapper, now
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.DATA_SYNC, ScheduleType.IMMEDIATE, null, null, null,
                Map.of("source", "s", "destination", "d", "simulateStepDelayMs", 501), mapper, now
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.DATA_SYNC, ScheduleType.IMMEDIATE, null, 60_001L, null,
                Map.of("source", "s", "destination", "d"), mapper, now
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.DATA_SYNC, ScheduleType.IMMEDIATE, null, null, 3,
                Map.of("source", "s", "destination", "d"), mapper, now
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.DATA_SYNC, ScheduleType.DELAYED, now.plusSeconds(7200), null, null,
                Map.of("source", "s", "destination", "d"), mapper, now
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.REPORT_GENERATION, ScheduleType.IMMEDIATE, null, null, null,
                Map.of("reportType", "summary", "format", "JSON", "sections", 11), mapper, now
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceJobPolicy(
                demoUser, JobType.REPORT_GENERATION, ScheduleType.IMMEDIATE, null, null, null,
                Map.of(
                        "reportType", "summary",
                        "format", "JSON",
                        "sections", List.of(Map.of(
                                "name", "big-table",
                                "type", "TABLE",
                                "columns", List.of("a"),
                                "rows", java.util.Collections.nCopies(101, List.of("v"))
                        ))
                ),
                mapper, now
        )).isInstanceOf(BadRequestException.class);
    }

    @Test
    void rejectsSubMinuteCronAndExcessActiveSchedulesForDemoUsers() {
        CronExpression everySecond = CronExpression.parse("* * * * * *");
        CronExpression everyMinute = CronExpression.parse("0 * * * * *");

        assertThatThrownBy(() -> enforcer.enforceScheduleCreatePolicy(
                demoUser, JobType.DATA_SYNC, everySecond, ZoneOffset.UTC,
                null, null, Map.of("source", "s", "destination", "d"), mapper, 0L
        )).isInstanceOf(BadRequestException.class);

        assertThatThrownBy(() -> enforcer.enforceScheduleCreatePolicy(
                demoUser, JobType.DATA_SYNC, everyMinute, ZoneOffset.UTC,
                null, null, Map.of("source", "s", "destination", "d"), mapper, 3L
        )).isInstanceOf(BadRequestException.class);

        DemoPolicyEnforcer.EffectiveExecutionCaps ok = enforcer.enforceScheduleCreatePolicy(
                demoUser, JobType.DATA_SYNC, everyMinute, ZoneOffset.UTC,
                null, null, Map.of("source", "s", "destination", "d"), mapper, 2L
        );
        assertThat(ok.timeoutMs()).isEqualTo(60_000L);
        assertThat(ok.maxRetries()).isEqualTo(2);
    }
}
