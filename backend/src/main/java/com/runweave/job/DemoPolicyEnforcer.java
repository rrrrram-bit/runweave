package com.runweave.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.config.DemoProperties;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ForbiddenException;
import com.runweave.worker.handler.InvalidJobPayloadException;
import com.runweave.worker.handler.JobPayloadSupport;
import com.runweave.worker.handler.report.ReportDocument;
import com.runweave.worker.handler.report.ReportPayloadParser;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.Objects;

/**
 * Shared enforcement of restricted {@code DEMO} account limits across job and schedule entry points.
 * Standard {@code USER} and {@code ADMIN} accounts retain full configured defaults and capabilities.
 */
@Service
public class DemoPolicyEnforcer {

    private static final long DEFAULT_TIMEOUT_MS = 300_000L;
    private static final int DEFAULT_MAX_RETRIES = 3;
    private static final long MIN_DEMO_CRON_INTERVAL_SECONDS = 60L;

    private final DemoProperties demoProperties;

    public DemoPolicyEnforcer(DemoProperties demoProperties) {
        this.demoProperties = Objects.requireNonNull(demoProperties, "demoProperties must not be null");
    }

    public static DemoPolicyEnforcer defaults() {
        return new DemoPolicyEnforcer(DemoProperties.defaults());
    }

    public record EffectiveExecutionCaps(long timeoutMs, int maxRetries) {
    }

    public EffectiveExecutionCaps enforceJobPolicy(
            AuthenticatedUser user,
            JobType jobType,
            ScheduleType scheduleType,
            Instant scheduledAt,
            Long requestedTimeoutMs,
            Integer requestedMaxRetries,
            Map<String, Object> validatedPayload,
            ObjectMapper mapper,
            Instant now
    ) {
        if (user == null || !user.isDemo()) {
            return standardExecutionCaps(requestedTimeoutMs, requestedMaxRetries);
        }

        enforceCommonDemoJobTypeAndPayload(jobType, validatedPayload, mapper);
        if (scheduleType == ScheduleType.DELAYED && scheduledAt != null) {
            Instant maxAllowedAt = now.plusSeconds(demoProperties.maxScheduleDelaySeconds());
            if (scheduledAt.isAfter(maxAllowedAt)) {
                throw new BadRequestException(
                        "Demo accounts cannot schedule delayed jobs more than "
                                + demoProperties.maxScheduleDelaySeconds() + " seconds in the future"
                );
            }
        }
        return enforceExecutionCaps(requestedTimeoutMs, requestedMaxRetries);
    }

    public EffectiveExecutionCaps enforceScheduleCreatePolicy(
            AuthenticatedUser user,
            JobType jobType,
            CronExpression cron,
            ZoneId zone,
            Long requestedTimeoutMs,
            Integer requestedMaxRetries,
            Map<String, Object> validatedPayload,
            ObjectMapper mapper,
            long currentActiveSchedules
    ) {
        if (user == null || !user.isDemo()) {
            return standardExecutionCaps(requestedTimeoutMs, requestedMaxRetries);
        }

        enforceCommonDemoJobTypeAndPayload(jobType, validatedPayload, mapper);
        enforceScheduleLimits(currentActiveSchedules, cron, zone);
        return enforceExecutionCaps(requestedTimeoutMs, requestedMaxRetries);
    }

    public void enforceScheduleResumePolicy(
            AuthenticatedUser user,
            CronExpression cron,
            ZoneId zone,
            long currentActiveSchedules
    ) {
        if (user == null || !user.isDemo()) {
            return;
        }
        enforceScheduleLimits(currentActiveSchedules, cron, zone);
    }

    private void enforceCommonDemoJobTypeAndPayload(
            JobType jobType,
            Map<String, Object> validatedPayload,
            ObjectMapper mapper
    ) {
        if (jobType == JobType.HTTP_WEBHOOK) {
            throw new ForbiddenException("Demo accounts are not permitted to create HTTP_WEBHOOK jobs or schedules");
        }
        JobPayloadSupport.validateSubmissionPayload(validatedPayload, mapper, demoProperties.maxPayloadBytes());

        Map<String, Object> payload = validatedPayload != null ? validatedPayload : Map.of();
        try {
            if (jobType == JobType.DATA_SYNC) {
                JobPayloadSupport.optionalInt(payload, "recordCount", 250, 0, demoProperties.maxDataSyncRecords());
                JobPayloadSupport.optionalInt(payload, "simulateStepDelayMs", 0, 0, demoProperties.maxStepDelayMs());
            } else if (jobType == JobType.REPORT_GENERATION) {
                JobPayloadSupport.optionalInt(payload, "simulateStepDelayMs", 0, 0, demoProperties.maxStepDelayMs());
                ReportDocument doc = ReportPayloadParser.validatePayload(payload);
                enforceReportDocumentCaps(doc);
            }
        } catch (InvalidJobPayloadException ex) {
            throw new BadRequestException("demo-limit-exceeded", ex.getMessage());
        }
    }

    private void enforceReportDocumentCaps(ReportDocument doc) {
        if (doc.sections().size() > demoProperties.maxReportSections()) {
            throw new BadRequestException(
                    "demo-limit-exceeded",
                    "Demo accounts support at most " + demoProperties.maxReportSections() + " report sections"
            );
        }
        long totalChars = countChars(doc.title()) + countChars(doc.executiveSummary());
        for (ReportDocument.ReportSection section : doc.sections()) {
            for (String p : section.paragraphs()) {
                totalChars += countChars(p);
            }
            if (section.table() != null) {
                if (section.table().rows().size() > demoProperties.maxReportTableRows()) {
                    throw new BadRequestException(
                            "demo-limit-exceeded",
                            "Demo accounts support at most " + demoProperties.maxReportTableRows() + " rows per table"
                    );
                }
                for (var row : section.table().rows()) {
                    for (String cell : row) {
                        totalChars += countChars(cell);
                    }
                }
            }
        }
        if (totalChars > demoProperties.maxReportTextChars()) {
            throw new BadRequestException(
                    "demo-limit-exceeded",
                    "Demo report text content exceeds limit of " + demoProperties.maxReportTextChars() + " characters"
            );
        }
    }

    private void enforceScheduleLimits(long currentActiveSchedules, CronExpression cron, ZoneId zone) {
        if (currentActiveSchedules >= demoProperties.maxActiveSchedules()) {
            throw new BadRequestException(
                    "demo-limit-exceeded",
                    "Demo accounts are limited to " + demoProperties.maxActiveSchedules() + " active schedules"
            );
        }
        ZonedDateTime first = cron.next(ZonedDateTime.now(zone));
        if (first == null) {
            throw new BadRequestException("Cron expression has no future occurrences");
        }
        ZonedDateTime second = cron.next(first);
        if (second != null && Duration.between(first, second).getSeconds() < MIN_DEMO_CRON_INTERVAL_SECONDS) {
            throw new BadRequestException(
                    "demo-limit-exceeded",
                    "Demo recurring schedules must have an interval of at least "
                            + MIN_DEMO_CRON_INTERVAL_SECONDS + " seconds"
            );
        }
    }

    private EffectiveExecutionCaps enforceExecutionCaps(Long requestedTimeoutMs, Integer requestedMaxRetries) {
        long maxTimeout = demoProperties.maxTimeoutMs();
        long timeoutMs = requestedTimeoutMs != null
                ? requestedTimeoutMs
                : Math.min(DEFAULT_TIMEOUT_MS, maxTimeout);
        if (timeoutMs > maxTimeout) {
            throw new BadRequestException(
                    "demo-limit-exceeded",
                    "Demo account job timeoutMs cannot exceed " + maxTimeout + " ms"
            );
        }

        int maxAllowedRetries = demoProperties.maxRetries();
        int maxRetries = requestedMaxRetries != null
                ? requestedMaxRetries
                : Math.min(DEFAULT_MAX_RETRIES, maxAllowedRetries);
        if (maxRetries > maxAllowedRetries) {
            throw new BadRequestException(
                    "demo-limit-exceeded",
                    "Demo account maxRetries cannot exceed " + maxAllowedRetries
            );
        }
        return new EffectiveExecutionCaps(timeoutMs, maxRetries);
    }

    private static EffectiveExecutionCaps standardExecutionCaps(Long requestedTimeoutMs, Integer requestedMaxRetries) {
        return new EffectiveExecutionCaps(
                requestedTimeoutMs != null ? requestedTimeoutMs : DEFAULT_TIMEOUT_MS,
                requestedMaxRetries != null ? requestedMaxRetries : DEFAULT_MAX_RETRIES
        );
    }

    private static long countChars(String s) {
        return s == null ? 0L : s.length();
    }
}
