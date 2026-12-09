package com.runweave.worker.handler;

import com.runweave.common.domain.JobType;
import com.runweave.worker.JobLogService;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Deterministic demo/simulation handler for {@link JobType#REPORT_GENERATION}.
 * Does not generate real production reports or write external files.
 *
 * <p><strong>Input payload contract:</strong>
 * <ul>
 *   <li>{@code reportType} (String, required, non-blank)</li>
 *   <li>{@code format} (String, optional, default "PDF", allowed: PDF, CSV, JSON)</li>
 *   <li>{@code sections} (List of non-blank Strings or Integer 1..50, optional, default 3)</li>
 *   <li>{@code simulateFailure} (Boolean, optional, default false)</li>
 *   <li>{@code retryable} (Boolean, optional, default true when {@code simulateFailure} is true)</li>
 *   <li>{@code failureReason} (String, optional)</li>
 *   <li>{@code simulateStepDelayMs} (Integer, optional, default 0, range 0..5000)</li>
 * </ul>
 *
 * <p><strong>Output {@code resultSummary} contract:</strong>
 * {@code mode="SIMULATED"}, {@code reportType}, {@code format},
 * {@code sectionsGenerated}, {@code artifactName}, {@code estimatedBytes}.
 */
@Component
@Profile({"worker", "all"})
public class ReportGenerationJobHandler implements JobHandler {

    private static final Set<String> ALLOWED_FORMATS = Set.of("PDF", "CSV", "JSON");
    private static final int DEFAULT_SECTIONS = 3;
    private static final int MAX_SECTIONS = 50;
    private static final int MAX_STEP_DELAY_MS = 5_000;

    private final JobLogService jobLogService;

    public ReportGenerationJobHandler(JobLogService jobLogService) {
        this.jobLogService = Objects.requireNonNull(jobLogService, "jobLogService must not be null");
    }

    @Override
    public JobType getSupportedType() {
        return JobType.REPORT_GENERATION;
    }

    @Override
    public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
        Objects.requireNonNull(context, "context must not be null");
        checkInterrupted(context);

        Map<String, Object> payload = context.payload();
        String reportType = JobPayloadSupport.requireNonBlankString(payload, "reportType");
        String format = parseFormat(payload);
        List<String> sectionNames = JobPayloadSupport.parseSections(payload, DEFAULT_SECTIONS, MAX_SECTIONS);
        boolean simulateFailure = JobPayloadSupport.optionalBoolean(payload, "simulateFailure", false);
        boolean retryable = JobPayloadSupport.optionalBoolean(payload, "retryable", true);
        String failureReason = JobPayloadSupport.optionalString(payload, "failureReason", "Simulated report generation failure");
        int stepDelayMs = JobPayloadSupport.optionalInt(payload, "simulateStepDelayMs", 0, 0, MAX_STEP_DELAY_MS);

        jobLogService.infoBestEffort(context.executionId(),
                "Starting simulated report generation for '" + reportType + "' (" + format + ")",
                Map.of(
                        "jobId", context.jobId().toString(),
                        "attemptNumber", context.attemptNumber(),
                        "reportType", reportType,
                        "format", format,
                        "sectionCount", sectionNames.size()
                ));

        for (int i = 0; i < sectionNames.size(); i++) {
            checkInterrupted(context);
            if (stepDelayMs > 0) {
                try {
                    Thread.sleep(stepDelayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    jobLogService.warnBestEffort(context.executionId(),
                            "Simulated report generation interrupted at section '" + sectionNames.get(i) + "'");
                    throw e;
                }
            }
            if (simulateFailure && i == 0) {
                jobLogService.errorBestEffort(context.executionId(),
                        "Simulated report generation failed: " + failureReason,
                        Map.of("section", sectionNames.get(i), "retryable", retryable));
                return JobExecutionResult.failure(failureReason, retryable);
            }
        }

        String sanitizedSlug = reportType.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "-");
        String artifactName = "report-" + sanitizedSlug + "-" + context.executionId() + "." + format.toLowerCase(Locale.ROOT);
        int estimatedBytes = 1024 + (sectionNames.size() * 2048);

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("mode", "SIMULATED");
        summary.put("reportType", reportType);
        summary.put("format", format);
        summary.put("sectionsGenerated", sectionNames.size());
        summary.put("artifactName", artifactName);
        summary.put("estimatedBytes", estimatedBytes);

        jobLogService.infoBestEffort(context.executionId(),
                "Completed simulated report generation: " + artifactName,
                summary);

        return JobExecutionResult.success(summary);
    }

    private void checkInterrupted(JobExecutionContext context) throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            jobLogService.warnBestEffort(context.executionId(), "Simulated report generation interrupted before completion");
            throw new InterruptedException("ReportGenerationJobHandler interrupted for execution " + context.executionId());
        }
    }

    private static String parseFormat(Map<String, Object> payload) {
        Object raw = payload.get("format");
        if (raw == null) {
            return "PDF";
        }
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field 'format' must be a non-blank string");
        }
        String normalized = str.trim().toUpperCase(Locale.ROOT);
        if (!ALLOWED_FORMATS.contains(normalized)) {
            throw new InvalidJobPayloadException("Unsupported report format '" + str + "'; expected PDF, CSV, or JSON");
        }
        return normalized;
    }
}

