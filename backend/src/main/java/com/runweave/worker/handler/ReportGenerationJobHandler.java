package com.runweave.worker.handler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.artifact.Artifact;
import com.runweave.artifact.ArtifactService;
import com.runweave.common.domain.JobType;
import com.runweave.worker.JobLogService;
import com.runweave.worker.handler.report.CorporatePdfReportRenderer;
import com.runweave.worker.handler.report.ReportDocument;
import com.runweave.worker.handler.report.ReportPayloadParser;
import com.runweave.worker.handler.report.ReportSectionType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * Generates real PDF, JSON, and CSV corporate report artifacts for {@link JobType#REPORT_GENERATION}
 * and stages them via {@link ArtifactService}. Staged artifacts remain private until
 * {@link com.runweave.worker.JobExecutionFinalizer} promotes them to {@code READY}
 * during successful fenced finalization.
 *
 * <p><strong>Output {@code resultSummary} contract:</strong>
 * {@code artifactId}, {@code artifactName}, {@code contentType}, {@code format},
 * {@code fileSize}, {@code sha256Checksum}, {@code reportType}, {@code title},
 * {@code sectionsGenerated}.
 */
@Component
@Profile({"worker", "all"})
public class ReportGenerationJobHandler implements JobHandler {

    private static final String CONTENT_TYPE_PDF = "application/pdf";
    private static final String CONTENT_TYPE_JSON = "application/json";
    private static final String CONTENT_TYPE_CSV = "text/csv";
    private static final String SECTION_STATUS_GENERATED = "GENERATED";
    private static final Pattern ORDINARY_NEGATIVE_NUMBER_PATTERN = Pattern.compile("^-\\d+(?:\\.\\d+)?$");
    private static final List<String> CSV_HEADERS = List.of(
            "job_id",
            "execution_id",
            "attempt_number",
            "report_type",
            "format",
            "section_index",
            "section_name",
            "status"
    );
    private static final List<String> STRUCTURED_CSV_HEADERS = List.of(
            "job_id",
            "execution_id",
            "attempt_number",
            "report_type",
            "format",
            "section_index",
            "section_name",
            "status",
            "section_type",
            "entry_kind",
            "item_key",
            "item_value",
            "item_unit"
    );
    private static final int MAX_SLUG_LENGTH = 64;

    private final JobLogService jobLogService;
    private final ArtifactService artifactService;
    private final ObjectMapper objectMapper;
    private final CorporatePdfReportRenderer pdfRenderer;

    @Autowired
    public ReportGenerationJobHandler(
            JobLogService jobLogService,
            ArtifactService artifactService,
            ObjectMapper objectMapper
    ) {
        this(jobLogService, artifactService, objectMapper, new CorporatePdfReportRenderer());
    }

    ReportGenerationJobHandler(
            JobLogService jobLogService,
            ArtifactService artifactService,
            ObjectMapper objectMapper,
            CorporatePdfReportRenderer pdfRenderer
    ) {
        this.jobLogService = Objects.requireNonNull(jobLogService, "jobLogService must not be null");
        this.artifactService = Objects.requireNonNull(artifactService, "artifactService must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.pdfRenderer = Objects.requireNonNull(pdfRenderer, "pdfRenderer must not be null");
    }

    @Override
    public JobType getSupportedType() {
        return JobType.REPORT_GENERATION;
    }

    @Override
    public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
        Objects.requireNonNull(context, "context must not be null");
        checkCancellationOrInterruption(context);

        ReportPayloadParser.ParsedReportRequest request = ReportPayloadParser.parse(context, Instant.now());
        ReportDocument document = request.document();
        String format = document.format();

        jobLogService.infoBestEffort(context.executionId(),
                "Starting " + format + " report generation for '" + document.reportType() + "'",
                Map.of(
                        "jobId", context.jobId().toString(),
                        "attemptNumber", context.attemptNumber(),
                        "reportType", document.reportType(),
                        "format", format,
                        "sectionCount", document.sections().size()
                ));

        Thread callingThread = Thread.currentThread();
        Object cancelScopeLock = new Object();
        AtomicBoolean cancelScopeActive = new AtomicBoolean(true);
        AutoCloseable cancelRegistration = context.executionControl().onCancel(() -> {
            synchronized (cancelScopeLock) {
                if (cancelScopeActive.get()) {
                    callingThread.interrupt();
                }
            }
        });
        try {
            List<ReportDocument.ReportSection> sections = document.sections();
            for (int i = 0; i < sections.size(); i++) {
                checkCancellationOrInterruption(context);
                if (request.stepDelayMs() > 0) {
                    try {
                        Thread.sleep(request.stepDelayMs());
                    } catch (InterruptedException e) {
                        jobLogService.warnBestEffort(context.executionId(),
                                "Report generation interrupted at section '" + sections.get(i).name() + "'");
                        if (!context.executionControl().deadlineExceeded()) {
                            Thread.currentThread().interrupt();
                        }
                        throw e;
                    }
                    checkCancellationOrInterruption(context);
                }

                if (request.simulateFailure() && i == 0) {
                    jobLogService.errorBestEffort(context.executionId(),
                            "Report generation failed: " + request.failureReason(),
                            Map.of("section", sections.get(i).name(), "retryable", request.retryable()));
                    return JobExecutionResult.failure(request.failureReason(), request.retryable());
                }
            }

            byte[] reportBytes;
            String contentType;
            switch (format) {
                case ReportPayloadParser.FORMAT_PDF -> {
                    reportBytes = renderPdfSafely(context, document);
                    contentType = CONTENT_TYPE_PDF;
                }
                case ReportPayloadParser.FORMAT_CSV -> {
                    reportBytes = buildCsvReport(context, document);
                    contentType = CONTENT_TYPE_CSV;
                }
                case ReportPayloadParser.FORMAT_JSON -> {
                    try {
                        reportBytes = buildJsonReport(context, document);
                    } catch (JsonProcessingException ex) {
                        jobLogService.errorBestEffort(context.executionId(),
                                "Failed to serialize JSON report artifact",
                                Map.of("format", format, "errorType", ex.getClass().getSimpleName()));
                        return JobExecutionResult.nonRetryableFailure(
                                "Failed to serialize JSON report: " + ex.getOriginalMessage());
                    }
                    contentType = CONTENT_TYPE_JSON;
                }
                default -> throw new InvalidJobPayloadException("Unsupported report format: " + format);
            }

            checkCancellationOrInterruption(context);

            String artifactFilename = buildArtifactFilename(document.reportType(), context.executionId(), format);
            Artifact stagedArtifact;
            try {
                stagedArtifact = artifactService.stageArtifact(
                        context.jobId(),
                        context.executionId(),
                        artifactFilename,
                        contentType,
                        format,
                        reportBytes
                );
            } catch (RuntimeException ex) {
                jobLogService.errorBestEffort(context.executionId(),
                        "Failed to stage report artifact: " + ex.getClass().getSimpleName(),
                        Map.of("format", format, "artifactName", artifactFilename));
                throw ex;
            }

            Map<String, Object> summary = new LinkedHashMap<>();
            if (stagedArtifact.getId() != null) {
                summary.put("artifactId", stagedArtifact.getId().toString());
            }
            summary.put("artifactName", stagedArtifact.getFilename());
            summary.put("contentType", stagedArtifact.getContentType());
            summary.put("format", stagedArtifact.getFormat());
            summary.put("fileSize", stagedArtifact.getFileSize());
            summary.put("sha256Checksum", stagedArtifact.getSha256Checksum());
            summary.put("reportType", document.reportType());
            summary.put("title", document.title());
            summary.put("sectionsGenerated", document.sections().size());

            jobLogService.infoBestEffort(context.executionId(),
                    "Staged " + format + " report artifact: " + stagedArtifact.getFilename(),
                    summary);

            return JobExecutionResult.success(summary);
        } finally {
            synchronized (cancelScopeLock) {
                cancelScopeActive.set(false);
            }
            try {
                cancelRegistration.close();
            } catch (Exception ex) {
                if (ex instanceof InterruptedException ie) {
                    throw ie;
                }
                if (ex instanceof RuntimeException re) {
                    throw re;
                }
                throw new IllegalStateException("Unexpected error closing cancellation registration", ex);
            }
        }
    }

    private byte[] renderPdfSafely(JobExecutionContext context, ReportDocument document)
            throws InterruptedException {
        try {
            byte[] pdfBytes = pdfRenderer.render(document, () -> checkCancellationOrInterruption(context));
            validatePdfBytes(pdfBytes);
            return pdfBytes;
        } catch (InterruptedException ex) {
            throw ex;
        } catch (RuntimeException ex) {
            jobLogService.errorBestEffort(context.executionId(),
                    "Failed to render PDF report: " + ex.getClass().getSimpleName(),
                    Map.of("reportType", document.reportType()));
            throw ex;
        }
    }

    private static void validatePdfBytes(byte[] pdfBytes) {
        if (pdfBytes == null || pdfBytes.length < 8
                || pdfBytes[0] != '%'
                || pdfBytes[1] != 'P'
                || pdfBytes[2] != 'D'
                || pdfBytes[3] != 'F'
                || pdfBytes[4] != '-') {
            throw new IllegalStateException("Rendered PDF output is empty or lacks valid %PDF- header");
        }
    }

    private byte[] buildCsvReport(JobExecutionContext context, ReportDocument document)
            throws InterruptedException {
        boolean hasStructuredData = document.executiveSummaryProvided()
                || !document.metadata().isEmpty()
                || document.sections().stream().anyMatch(ReportDocument.ReportSection::contentProvided);

        String jobId = document.jobId().toString();
        String executionId = document.executionId().toString();
        String attemptNumber = Integer.toString(document.attemptNumber());

        StringBuilder csv = new StringBuilder();
        if (!hasStructuredData) {
            csv.append(formatCsvRow(CSV_HEADERS)).append('\n');
            for (ReportDocument.ReportSection section : document.sections()) {
                checkCancellationOrInterruption(context);
                List<String> row = List.of(
                        jobId,
                        executionId,
                        attemptNumber,
                        document.reportType(),
                        document.format(),
                        Integer.toString(section.index()),
                        section.name(),
                        SECTION_STATUS_GENERATED
                );
                csv.append(formatCsvRow(row)).append('\n');
            }
            return csv.toString().getBytes(StandardCharsets.UTF_8);
        }

        csv.append(formatCsvRow(STRUCTURED_CSV_HEADERS)).append('\n');

        appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                "0", "Report Metadata", document.reportStatus(), "METADATA", "REPORT_INFO",
                "title", document.title(), "");
        appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                "0", "Report Metadata", document.reportStatus(), "METADATA", "REPORT_INFO",
                "companyName", document.companyName(), "");
        appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                "0", "Report Metadata", document.reportStatus(), "METADATA", "REPORT_INFO",
                "confidentiality", document.confidentiality(), "");
        for (Map.Entry<String, String> entry : document.metadata().entrySet()) {
            checkCancellationOrInterruption(context);
            appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                    "0", "Report Metadata", document.reportStatus(), "METADATA", "CUSTOM_METADATA",
                    entry.getKey(), entry.getValue(), "");
        }
        if (document.executiveSummaryProvided()) {
            appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                    "0", "Executive Summary", SECTION_STATUS_GENERATED, "TEXT", "EXECUTIVE_SUMMARY",
                    "executiveSummary", document.executiveSummary(), "");
        }

        for (ReportDocument.ReportSection section : document.sections()) {
            checkCancellationOrInterruption(context);
            String sectionIdx = Integer.toString(section.index());
            String sectionType = section.type().name();

            for (int p = 0; p < section.paragraphs().size(); p++) {
                checkCancellationOrInterruption(context);
                String kind = section.contentProvided() ? "PARAGRAPH" : "SECTION_PLACEHOLDER";
                appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                        sectionIdx, section.name(), SECTION_STATUS_GENERATED, sectionType, kind,
                        "paragraph-" + (p + 1), section.paragraphs().get(p), "");
            }

            if (section.type() == ReportSectionType.TABLE && section.table() != null) {
                ReportDocument.ReportTable table = section.table();
                List<String> columns = table.columns();
                for (int c = 0; c < columns.size(); c++) {
                    appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                            sectionIdx, section.name(), SECTION_STATUS_GENERATED, sectionType, "TABLE_COLUMN",
                            "col-" + (c + 1), columns.get(c), "");
                }
                List<List<String>> rows = table.rows();
                for (int r = 0; r < rows.size(); r++) {
                    checkCancellationOrInterruption(context);
                    List<String> rowCells = rows.get(r);
                    for (int c = 0; c < columns.size(); c++) {
                        appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                                sectionIdx, section.name(), SECTION_STATUS_GENERATED, sectionType, "TABLE_CELL",
                                "row-" + (r + 1) + ":" + columns.get(c), rowCells.get(c), "");
                    }
                }
            } else if (section.type() == ReportSectionType.METRICS) {
                for (ReportDocument.ReportMetric metric : section.metrics()) {
                    checkCancellationOrInterruption(context);
                    String metricStatus = metric.status() != null ? metric.status() : SECTION_STATUS_GENERATED;
                    String metricUnit = metric.unit() != null ? metric.unit() : "";
                    appendStructuredCsvRow(csv, jobId, executionId, attemptNumber, document,
                            sectionIdx, section.name(), metricStatus, sectionType, "METRIC",
                            metric.label(), metric.value(), metricUnit);
                }
            }
        }
        return csv.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void appendStructuredCsvRow(
            StringBuilder csv,
            String jobId,
            String executionId,
            String attemptNumber,
            ReportDocument document,
            String sectionIndex,
            String sectionName,
            String status,
            String sectionType,
            String entryKind,
            String itemKey,
            String itemValue,
            String itemUnit
    ) {
        csv.append(formatCsvRow(List.of(
                jobId,
                executionId,
                attemptNumber,
                document.reportType(),
                document.format(),
                sectionIndex,
                sectionName,
                status != null ? status : "",
                sectionType,
                entryKind,
                itemKey != null ? itemKey : "",
                itemValue != null ? itemValue : "",
                itemUnit != null ? itemUnit : ""
        ))).append('\n');
    }

    private byte[] buildJsonReport(JobExecutionContext context, ReportDocument document)
            throws InterruptedException, JsonProcessingException {
        checkCancellationOrInterruption(context);

        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("jobId", document.jobId().toString());
        metadata.put("executionId", document.executionId().toString());
        metadata.put("attemptNumber", document.attemptNumber());
        metadata.put("reportType", document.reportType());
        metadata.put("format", document.format());
        metadata.put("title", document.title());
        metadata.put("companyName", document.companyName());
        metadata.put("confidentiality", document.confidentiality());
        metadata.put("reportStatus", document.reportStatus());
        metadata.put("generatedAt", document.generatedAt().toString());
        metadata.put("sectionCount", document.sections().size());
        if (!document.metadata().isEmpty()) {
            metadata.put("custom", document.metadata());
        }

        List<Map<String, Object>> sectionsPayload = new ArrayList<>(document.sections().size());
        for (ReportDocument.ReportSection section : document.sections()) {
            checkCancellationOrInterruption(context);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("index", section.index());
            entry.put("name", section.name());
            entry.put("type", section.type().name());
            entry.put("status", SECTION_STATUS_GENERATED);
            if (section.type() == ReportSectionType.TEXT) {
                entry.put("paragraphs", section.paragraphs());
            } else if (section.type() == ReportSectionType.TABLE && section.table() != null) {
                if (!section.paragraphs().isEmpty()) {
                    entry.put("paragraphs", section.paragraphs());
                }
                entry.put("columns", section.table().columns());
                entry.put("rows", section.table().rows());
            } else if (section.type() == ReportSectionType.METRICS) {
                if (!section.paragraphs().isEmpty()) {
                    entry.put("paragraphs", section.paragraphs());
                }
                entry.put("metrics", section.metrics());
            }
            sectionsPayload.add(entry);
        }

        Map<String, Object> output = new LinkedHashMap<>();
        output.put("metadata", metadata);
        output.put("executiveSummary", document.executiveSummary());
        output.put("sections", sectionsPayload);

        return objectMapper.writeValueAsBytes(output);
    }

    static String formatCsvRow(List<String> fields) {
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < fields.size(); i++) {
            if (i > 0) {
                row.append(',');
            }
            row.append(escapeCsvField(fields.get(i)));
        }
        return row.toString();
    }

    /**
     * Neutralizes spreadsheet formula injection triggers before applying RFC-4180 CSV quoting.
     *
     * <p>Values starting with {@code \t}, {@code \r}, or whose first non-whitespace/non-control
     * character is {@code =}, {@code +}, {@code -}, or {@code @} are prefixed with a leading single
     * quote ({@code '}) inside the cell value so Excel, LibreOffice Calc, and Google Sheets treat
     * them as literal text rather than formulas. Strict ordinary negative decimal numbers matching
     * {@code ^-\d+(?:\.\d+)?$} (with no leading whitespace or operators) are exempted so numeric CSV
     * columns remain parseable as numbers; this trades literal display parity of prefixed non-numeric
     * cells (which carry a leading {@code '}) for formula-execution safety and preserves JSON/PDF untouched.
     */
    static String neutralizeCsvFormula(String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        if (ORDINARY_NEGATIVE_NUMBER_PATTERN.matcher(value).matches()) {
            return value;
        }
        char first = value.charAt(0);
        if (first == '\t' || first == '\r') {
            return "'" + value;
        }
        int idx = 0;
        while (idx < value.length()) {
            char c = value.charAt(idx);
            if (!Character.isWhitespace(c) && !Character.isSpaceChar(c) && !Character.isISOControl(c)) {
                break;
            }
            idx++;
        }
        if (idx < value.length()) {
            char lead = value.charAt(idx);
            if (lead == '=' || lead == '+' || lead == '-' || lead == '@') {
                return "'" + value;
            }
        }
        return value;
    }

    static String escapeCsvField(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        String safeValue = neutralizeCsvFormula(value);
        boolean needsQuotes = false;
        for (int i = 0; i < safeValue.length(); i++) {
            char c = safeValue.charAt(i);
            if (c == ',' || c == '"' || c == '\n' || c == '\r') {
                needsQuotes = true;
                break;
            }
        }
        if (!needsQuotes) {
            return safeValue;
        }
        StringBuilder escaped = new StringBuilder(safeValue.length() + 4);
        escaped.append('"');
        for (int i = 0; i < safeValue.length(); i++) {
            char c = safeValue.charAt(i);
            if (c == '"') {
                escaped.append("\"\"");
            } else {
                escaped.append(c);
            }
        }
        escaped.append('"');
        return escaped.toString();
    }

    static String buildArtifactFilename(String reportType, UUID executionId, String format) {
        String slug = reportType.toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9]+", "-")
                .replaceAll("^-+|-+$", "");
        if (slug.isEmpty()) {
            slug = "report";
        } else if (slug.length() > MAX_SLUG_LENGTH) {
            slug = slug.substring(0, MAX_SLUG_LENGTH).replaceAll("-+$", "");
            if (slug.isEmpty()) {
                slug = "report";
            }
        }
        return "report-" + slug + "-" + executionId + "." + format.toLowerCase(Locale.ROOT);
    }

    private void checkCancellationOrInterruption(JobExecutionContext context) throws InterruptedException {
        if (Thread.interrupted()) {
            try {
                jobLogService.warnBestEffort(context.executionId(), "Report generation interrupted before completion");
            } finally {
                if (!context.executionControl().deadlineExceeded()) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new InterruptedException("ReportGenerationJobHandler interrupted for execution " + context.executionId());
        }
        ExecutionControl control = context.executionControl();
        if (control.isExpired() || control.isCancelled()) {
            String reason = control.cancellationReason()
                    .map(Enum::name)
                    .orElse("CANCELLED");
            jobLogService.warnBestEffort(context.executionId(),
                    "Report generation cancelled (" + reason + ") before completion");
            throw new InterruptedException(
                    "ReportGenerationJobHandler cancelled (" + reason + ") for execution " + context.executionId());
        }
    }
}
