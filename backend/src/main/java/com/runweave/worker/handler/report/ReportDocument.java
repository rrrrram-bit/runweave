package com.runweave.worker.handler.report;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable, format-agnostic corporate report model used across PDF, JSON, and CSV renderers.
 */
public record ReportDocument(
        UUID jobId,
        UUID executionId,
        int attemptNumber,
        String reportType,
        String format,
        String title,
        String companyName,
        String confidentiality,
        String reportStatus,
        Instant generatedAt,
        String executiveSummary,
        boolean executiveSummaryProvided,
        Map<String, String> metadata,
        List<ReportSection> sections
) {

    public ReportDocument {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(executionId, "executionId must not be null");
        Objects.requireNonNull(reportType, "reportType must not be null");
        Objects.requireNonNull(format, "format must not be null");
        Objects.requireNonNull(title, "title must not be null");
        Objects.requireNonNull(companyName, "companyName must not be null");
        Objects.requireNonNull(confidentiality, "confidentiality must not be null");
        Objects.requireNonNull(reportStatus, "reportStatus must not be null");
        Objects.requireNonNull(generatedAt, "generatedAt must not be null");
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        sections = sections == null ? List.of() : List.copyOf(sections);
    }

    public record ReportSection(
            int index,
            String name,
            ReportSectionType type,
            List<String> paragraphs,
            ReportTable table,
            List<ReportMetric> metrics,
            boolean contentProvided
    ) {
        public ReportSection {
            Objects.requireNonNull(name, "name must not be null");
            Objects.requireNonNull(type, "type must not be null");
            paragraphs = paragraphs == null ? List.of() : List.copyOf(paragraphs);
            metrics = metrics == null ? List.of() : List.copyOf(metrics);
        }
    }

    public record ReportTable(
            List<String> columns,
            List<List<String>> rows
    ) {
        public ReportTable {
            columns = columns == null ? List.of() : List.copyOf(columns);
            rows = rows == null
                    ? List.of()
                    : rows.stream().map(List::copyOf).toList();
        }
    }

    public record ReportMetric(
            String label,
            String value,
            String unit,
            String status
    ) {
        public ReportMetric {
            Objects.requireNonNull(label, "label must not be null");
            Objects.requireNonNull(value, "value must not be null");
        }
    }
}
