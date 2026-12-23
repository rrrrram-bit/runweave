package com.runweave.worker.handler.report;

import com.runweave.worker.handler.InvalidJobPayloadException;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobPayloadSupport;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Validates and normalizes {@code REPORT_GENERATION} job payloads into a {@link ReportDocument}
 * and execution control options. Supports both structured section definitions and legacy
 * string/count section payloads without fabricating business data.
 */
public final class ReportPayloadParser {

    public static final String FORMAT_PDF = "PDF";
    public static final String FORMAT_JSON = "JSON";
    public static final String FORMAT_CSV = "CSV";

    public static final String DEFAULT_COMPANY_NAME = "RunWeave";
    public static final String DEFAULT_CONFIDENTIALITY = "CONFIDENTIAL";
    public static final String DEFAULT_REPORT_STATUS = "Generated";
    public static final String MISSING_SUMMARY_MESSAGE =
            "Executive summary data was not provided by the report producer.";
    public static final String MISSING_SECTION_CONTENT_MESSAGE =
            "No section content was provided by the report producer.";

    static final int DEFAULT_SECTIONS = 3;
    static final int MAX_SECTIONS = 50;
    static final int MAX_STEP_DELAY_MS = 5_000;
    static final int MAX_REPORT_TYPE_LENGTH = 120;
    static final int MAX_TITLE_LENGTH = 200;
    static final int MAX_COMPANY_LENGTH = 120;
    static final int MAX_CONFIDENTIALITY_LENGTH = 64;
    static final int MAX_SECTION_NAME_LENGTH = 150;
    static final int MAX_TEXT_LENGTH = 20_000;
    static final int MAX_TOTAL_TEXT_CHARS = 250_000;
    static final int MAX_TABLE_COLUMNS = 12;
    static final int MAX_TABLE_ROWS = 500;
    static final int MAX_TOTAL_TABLE_CELLS = 15_000;
    static final int MAX_COLUMN_NAME_LENGTH = 100;
    static final int MAX_CELL_LENGTH = 2_000;
    static final int MAX_METRICS = 30;
    static final int MAX_METADATA_ENTRIES = 20;

    private static final Set<String> ALLOWED_FORMATS = Set.of(FORMAT_PDF, FORMAT_JSON, FORMAT_CSV);

    private ReportPayloadParser() {
    }

    private static final java.util.UUID VALIDATION_PLACEHOLDER_UUID = new java.util.UUID(0L, 0L);

    public record ParsedReportRequest(
            ReportDocument document,
            boolean simulateFailure,
            boolean retryable,
            String failureReason,
            int stepDelayMs
    ) {
    }

    /**
     * Validates a submitted {@code REPORT_GENERATION} payload at API ingestion time using the exact
     * rules enforced by the worker handler.
     */
    public static ReportDocument validatePayload(Map<String, Object> payload) {
        JobExecutionContext validationContext = new JobExecutionContext(
                VALIDATION_PLACEHOLDER_UUID,
                VALIDATION_PLACEHOLDER_UUID,
                1,
                payload != null ? payload : Map.of()
        );
        return parse(validationContext, Instant.now()).document();
    }

    public static ParsedReportRequest parse(JobExecutionContext context, Instant generatedAt) {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(generatedAt, "generatedAt must not be null");

        Map<String, Object> payload = context.payload();
        TextBudget budget = new TextBudget(MAX_TOTAL_TEXT_CHARS);

        String reportType = requireCleanString(payload.get("reportType"), "reportType", MAX_REPORT_TYPE_LENGTH, budget);
        String format = parseFormat(payload.get("format"));
        String title = optionalSingleLineString(
                payload.get("title"), "title", deriveDefaultTitle(reportType), MAX_TITLE_LENGTH, budget);
        String companyName = optionalSingleLineString(
                payload.get("companyName"), "companyName", DEFAULT_COMPANY_NAME, MAX_COMPANY_LENGTH, budget);
        String confidentiality = optionalSingleLineString(
                payload.get("confidentiality"), "confidentiality", DEFAULT_CONFIDENTIALITY, MAX_CONFIDENTIALITY_LENGTH, budget);
        String reportStatus = optionalSingleLineString(
                payload.get("status"), "status", DEFAULT_REPORT_STATUS, 64, budget);

        String topSummary = optionalMultilineString(payload.get("executiveSummary"), "executiveSummary", budget);
        Map<String, String> metadata = parseMetadata(payload.get("metadata"), budget);

        List<ReportDocument.ReportSection> parsedSections = new ArrayList<>();
        parsedSections.addAll(parseSections(payload.get("sections"), budget));

        appendOptionalNarrativeSection(parsedSections, payload.get("observations"), "observations", "Observations", budget);
        appendOptionalNarrativeSection(parsedSections, payload.get("conclusions"), "conclusions", "Conclusions", budget);
        appendOptionalNarrativeSection(
                parsedSections, payload.get("recommendations"), "recommendations", "Recommendations", budget);

        if (parsedSections.size() > MAX_SECTIONS) {
            throw new InvalidJobPayloadException(
                    "Total report sections must not exceed " + MAX_SECTIONS);
        }

        // Resolve Executive Summary from top-level field or dedicated "Executive Summary" section
        String effectiveSummary = topSummary;
        boolean summaryProvided = topSummary != null;
        List<ReportDocument.ReportSection> finalSections = new ArrayList<>(parsedSections.size());
        int sectionNumber = 1;
        for (ReportDocument.ReportSection section : parsedSections) {
            if (!summaryProvided
                    && section.type() == ReportSectionType.TEXT
                    && "executive summary".equalsIgnoreCase(section.name().trim())
                    && section.contentProvided()) {
                effectiveSummary = String.join("\n\n", section.paragraphs());
                summaryProvided = true;
                // Keep in sections list with stable numbering for JSON/CSV, while PDF places it
                // prominently in the dedicated Executive Summary section.
            }
            finalSections.add(new ReportDocument.ReportSection(
                    sectionNumber++,
                    section.name(),
                    section.type(),
                    section.paragraphs(),
                    section.table(),
                    section.metrics(),
                    section.contentProvided()
            ));
        }

        if (!summaryProvided) {
            effectiveSummary = MISSING_SUMMARY_MESSAGE;
        }

        boolean simulateFailure = JobPayloadSupport.optionalBoolean(payload, "simulateFailure", false);
        boolean retryable = JobPayloadSupport.optionalBoolean(payload, "retryable", true);
        String failureReason = optionalFailureReason(payload.get("failureReason"));
        int stepDelayMs = JobPayloadSupport.optionalInt(payload, "simulateStepDelayMs", 0, 0, MAX_STEP_DELAY_MS);

        ReportDocument document = new ReportDocument(
                context.jobId(),
                context.executionId(),
                context.attemptNumber(),
                reportType,
                format,
                title,
                companyName,
                confidentiality,
                reportStatus,
                generatedAt,
                effectiveSummary,
                summaryProvided,
                metadata,
                finalSections
        );

        return new ParsedReportRequest(document, simulateFailure, retryable, failureReason, stepDelayMs);
    }

    private static String parseFormat(Object raw) {
        if (raw == null) {
            return FORMAT_PDF;
        }
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field 'format' must be a non-blank string");
        }
        String normalized = str.trim().toUpperCase(Locale.ROOT);
        if (!ALLOWED_FORMATS.contains(normalized)) {
            throw new InvalidJobPayloadException(
                    "Unsupported report format '" + str.trim() + "'; expected PDF, CSV, or JSON");
        }
        return normalized;
    }

    private static List<ReportDocument.ReportSection> parseSections(Object raw, TextBudget budget) {
        if (raw == null) {
            List<ReportDocument.ReportSection> defaults = new ArrayList<>(DEFAULT_SECTIONS);
            for (int i = 1; i <= DEFAULT_SECTIONS; i++) {
                defaults.add(legacyTextSection(i, "section-" + i));
            }
            return defaults;
        }

        if (raw instanceof Number) {
            int count = JobPayloadSupport.toExactInt(raw, "sections");
            if (count < 1 || count > MAX_SECTIONS) {
                throw new InvalidJobPayloadException("Payload field 'sections' must be between 1 and " + MAX_SECTIONS);
            }
            List<ReportDocument.ReportSection> generated = new ArrayList<>(count);
            for (int i = 1; i <= count; i++) {
                generated.add(legacyTextSection(i, "section-" + i));
            }
            return generated;
        }

        if (!(raw instanceof List<?> list)) {
            throw new InvalidJobPayloadException(
                    "Payload field 'sections' must be an integer (1.." + MAX_SECTIONS
                            + "), a list of section names, or a list of structured section objects");
        }
        if (list.isEmpty() || list.size() > MAX_SECTIONS) {
            throw new InvalidJobPayloadException(
                    "Payload field 'sections' list must have 1 to " + MAX_SECTIONS + " items");
        }

        Object first = list.getFirst();
        if (first instanceof String) {
            List<ReportDocument.ReportSection> sections = new ArrayList<>(list.size());
            for (int i = 0; i < list.size(); i++) {
                Object item = list.get(i);
                if (!(item instanceof String)) {
                    throw new InvalidJobPayloadException(
                            "Payload field 'sections' must not mix string names and structured section objects");
                }
                String name = requireCleanString(item, "sections[" + i + "]", MAX_SECTION_NAME_LENGTH, budget);
                sections.add(legacyTextSection(i + 1, name));
            }
            return sections;
        }

        if (first instanceof Map<?, ?>) {
            List<ReportDocument.ReportSection> sections = new ArrayList<>(list.size());
            for (int i = 0; i < list.size(); i++) {
                Object item = list.get(i);
                if (!(item instanceof Map<?, ?> map)) {
                    throw new InvalidJobPayloadException(
                            "Payload field 'sections[" + i + "]' must be a structured section object");
                }
                sections.add(parseStructuredSection(i + 1, map, budget));
            }
            return sections;
        }

        throw new InvalidJobPayloadException(
                "Every item in 'sections' must be a non-blank string or a structured section object");
    }

    private static ReportDocument.ReportSection legacyTextSection(int index, String name) {
        return new ReportDocument.ReportSection(
                index,
                name,
                ReportSectionType.TEXT,
                List.of(MISSING_SECTION_CONTENT_MESSAGE),
                null,
                List.of(),
                false
        );
    }

    private static ReportDocument.ReportSection parseStructuredSection(
            int index,
            Map<?, ?> rawSection,
            TextBudget budget
    ) {
        String prefix = "sections[" + (index - 1) + "]";
        String name = requireCleanString(rawSection.get("name"), prefix + ".name", MAX_SECTION_NAME_LENGTH, budget);
        ReportSectionType type = parseSectionType(rawSection, prefix);

        return switch (type) {
            case TEXT -> parseTextSection(index, name, rawSection, prefix, budget);
            case TABLE -> parseTableSection(index, name, rawSection, prefix, budget);
            case METRICS -> parseMetricsSection(index, name, rawSection, prefix, budget);
        };
    }

    private static ReportSectionType parseSectionType(Map<?, ?> rawSection, String prefix) {
        Object rawType = rawSection.get("type");
        if (rawType == null) {
            throw new InvalidJobPayloadException("Payload field '" + prefix + ".type' is required (TEXT, TABLE, or METRICS)");
        }
        if (!(rawType instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field '" + prefix + ".type' must be a non-blank string");
        }
        String normalized = str.trim().toUpperCase(Locale.ROOT);
        try {
            return ReportSectionType.valueOf(normalized);
        } catch (IllegalArgumentException ex) {
            throw new InvalidJobPayloadException(
                    "Unsupported section type '" + str.trim() + "' at '" + prefix
                            + ".type'; expected TEXT, TABLE, or METRICS");
        }
    }

    private static ReportDocument.ReportSection parseTextSection(
            int index,
            String name,
            Map<?, ?> rawSection,
            String prefix,
            TextBudget budget
    ) {
        List<String> paragraphs = parseParagraphs(
                rawSection.get("content"), rawSection.get("paragraphs"), prefix, budget);
        return new ReportDocument.ReportSection(
                index, name, ReportSectionType.TEXT, paragraphs, null, List.of(), true);
    }

    private static List<String> parseParagraphs(
            Object rawContent,
            Object rawParagraphs,
            String prefix,
            TextBudget budget
    ) {
        if (rawContent != null && rawParagraphs != null) {
            throw new InvalidJobPayloadException(
                    "Section '" + prefix + "' must specify either 'content' or 'paragraphs', not both");
        }
        if (rawParagraphs != null) {
            if (!(rawParagraphs instanceof List<?> list) || list.isEmpty()) {
                throw new InvalidJobPayloadException(
                        "Payload field '" + prefix + ".paragraphs' must be a non-empty list of strings");
            }
            List<String> result = new ArrayList<>(list.size());
            for (int i = 0; i < list.size(); i++) {
                result.add(requireMultilineString(list.get(i), prefix + ".paragraphs[" + i + "]", budget));
            }
            return result;
        }
        String single = requireMultilineString(rawContent, prefix + ".content", budget);
        return splitParagraphs(single);
    }

    private static ReportDocument.ReportSection parseTableSection(
            int index,
            String name,
            Map<?, ?> rawSection,
            String prefix,
            TextBudget budget
    ) {
        Object rawColumns = rawSection.get("columns");
        if (!(rawColumns instanceof List<?> colList) || colList.isEmpty()) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + prefix + ".columns' must be a non-empty list of column names");
        }
        if (colList.size() > MAX_TABLE_COLUMNS) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + prefix + ".columns' must not exceed " + MAX_TABLE_COLUMNS + " columns");
        }
        List<String> columns = new ArrayList<>(colList.size());
        for (int c = 0; c < colList.size(); c++) {
            columns.add(requireCleanString(colList.get(c), prefix + ".columns[" + c + "]", MAX_COLUMN_NAME_LENGTH, budget));
        }

        Object rawRows = rawSection.get("rows");
        if (!(rawRows instanceof List<?> rowList)) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + prefix + ".rows' must be a list of rows");
        }
        if (rowList.size() > MAX_TABLE_ROWS) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + prefix + ".rows' must not exceed " + MAX_TABLE_ROWS + " rows");
        }

        List<List<String>> rows = new ArrayList<>(rowList.size());
        for (int r = 0; r < rowList.size(); r++) {
            Object rowObj = rowList.get(r);
            if (!(rowObj instanceof List<?> cellList)) {
                throw new InvalidJobPayloadException(
                        "Payload field '" + prefix + ".rows[" + r + "]' must be a list of cell values");
            }
            if (cellList.size() != columns.size()) {
                throw new InvalidJobPayloadException(
                        "Table row '" + prefix + ".rows[" + r + "]' has " + cellList.size()
                                + " cells, expected " + columns.size() + " matching columns");
            }
            List<String> cells = new ArrayList<>(cellList.size());
            for (int c = 0; c < cellList.size(); c++) {
                budget.consumeTableCell();
                cells.add(formatCellValue(cellList.get(c), prefix + ".rows[" + r + "][" + c + "]", budget));
            }
            rows.add(cells);
        }

        List<String> introParagraphs = rawSection.get("content") != null
                ? splitParagraphs(requireMultilineString(rawSection.get("content"), prefix + ".content", budget))
                : List.of();

        return new ReportDocument.ReportSection(
                index,
                name,
                ReportSectionType.TABLE,
                introParagraphs,
                new ReportDocument.ReportTable(columns, rows),
                List.of(),
                true
        );
    }

    private static ReportDocument.ReportSection parseMetricsSection(
            int index,
            String name,
            Map<?, ?> rawSection,
            String prefix,
            TextBudget budget
    ) {
        Object rawMetrics = rawSection.get("metrics");
        if (!(rawMetrics instanceof List<?> metricsList) || metricsList.isEmpty()) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + prefix + ".metrics' must be a non-empty list of metric objects");
        }
        if (metricsList.size() > MAX_METRICS) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + prefix + ".metrics' must not exceed " + MAX_METRICS + " items");
        }

        List<ReportDocument.ReportMetric> metrics = new ArrayList<>(metricsList.size());
        for (int i = 0; i < metricsList.size(); i++) {
            Object item = metricsList.get(i);
            if (!(item instanceof Map<?, ?> map)) {
                throw new InvalidJobPayloadException(
                        "Payload field '" + prefix + ".metrics[" + i + "]' must be an object");
            }
            String mPrefix = prefix + ".metrics[" + i + "]";
            String label = requireSingleLineString(map.get("label"), mPrefix + ".label", MAX_COLUMN_NAME_LENGTH, budget);
            Object rawVal = map.get("value");
            if (rawVal == null) {
                throw new InvalidJobPayloadException("Payload field '" + mPrefix + ".value' is required");
            }
            String value = formatSingleLineScalarValue(rawVal, mPrefix + ".value", MAX_COLUMN_NAME_LENGTH, budget);
            if (value.isBlank()) {
                throw new InvalidJobPayloadException("Payload field '" + mPrefix + ".value' must not be blank");
            }
            String unit = optionalSingleLineString(map.get("unit"), mPrefix + ".unit", null, 32, budget);
            String status = optionalSingleLineString(map.get("status"), mPrefix + ".status", null, 48, budget);
            metrics.add(new ReportDocument.ReportMetric(label, value, unit, status));
        }

        List<String> introParagraphs = rawSection.get("content") != null
                ? splitParagraphs(requireMultilineString(rawSection.get("content"), prefix + ".content", budget))
                : List.of();

        return new ReportDocument.ReportSection(
                index, name, ReportSectionType.METRICS, introParagraphs, null, metrics, true);
    }

    private static void appendOptionalNarrativeSection(
            List<ReportDocument.ReportSection> target,
            Object raw,
            String fieldName,
            String heading,
            TextBudget budget
    ) {
        if (raw == null) {
            return;
        }
        boolean alreadyPresent = target.stream().anyMatch(s -> heading.equalsIgnoreCase(s.name().trim()));
        if (alreadyPresent) {
            return;
        }
        List<String> paragraphs;
        if (raw instanceof String) {
            paragraphs = splitParagraphs(requireMultilineString(raw, fieldName, budget));
        } else if (raw instanceof List<?> list && !list.isEmpty()) {
            paragraphs = new ArrayList<>(list.size());
            for (int i = 0; i < list.size(); i++) {
                paragraphs.add(requireMultilineString(list.get(i), fieldName + "[" + i + "]", budget));
            }
        } else {
            throw new InvalidJobPayloadException(
                    "Payload field '" + fieldName + "' must be a non-blank string or non-empty list of strings");
        }
        target.add(new ReportDocument.ReportSection(
                target.size() + 1, heading, ReportSectionType.TEXT, paragraphs, null, List.of(), true));
    }

    private static Map<String, String> parseMetadata(Object raw, TextBudget budget) {
        if (raw == null) {
            return Map.of();
        }
        if (!(raw instanceof Map<?, ?> map)) {
            throw new InvalidJobPayloadException("Payload field 'metadata' must be a JSON object");
        }
        if (map.size() > MAX_METADATA_ENTRIES) {
            throw new InvalidJobPayloadException(
                    "Payload field 'metadata' must not exceed " + MAX_METADATA_ENTRIES + " entries");
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String rawKey) || rawKey.isBlank()) {
                throw new InvalidJobPayloadException("Metadata keys must be non-blank strings");
            }
            String key = requireSingleLineString(rawKey, "metadata key", 80, budget);
            String val = entry.getValue() == null
                    ? ""
                    : formatScalarValue(entry.getValue(), "metadata." + key, 300, budget);
            result.put(key, val);
        }
        return result;
    }

    private static String formatCellValue(Object raw, String fieldName, TextBudget budget) {
        if (raw == null) {
            budget.consume(1);
            return "";
        }
        String formatted = formatScalarValue(raw, fieldName, MAX_CELL_LENGTH, budget);
        if (formatted.isEmpty()) {
            budget.consume(1);
        }
        return formatted;
    }

    private static String formatScalarValue(Object raw, String fieldName, int maxLength, TextBudget budget) {
        if (raw instanceof String s) {
            rejectNullBytes(s, fieldName);
            String normalized = normalizeLineEndings(s);
            if (normalized.length() > maxLength) {
                throw new InvalidJobPayloadException(
                        "Payload field '" + fieldName + "' exceeds maximum length of " + maxLength);
            }
            budget.consume(normalized.length());
            return normalized;
        }
        if (raw instanceof Number || raw instanceof Boolean) {
            String str = String.valueOf(raw);
            budget.consume(str.length());
            return str;
        }
        throw new InvalidJobPayloadException(
                "Payload field '" + fieldName + "' must be a scalar value (string, number, boolean, or null)");
    }

    private static String optionalSingleLineString(
            Object raw,
            String fieldName,
            String defaultValue,
            int maxLength,
            TextBudget budget
    ) {
        if (raw == null) {
            return defaultValue;
        }
        return requireSingleLineString(raw, fieldName, maxLength, budget);
    }

    private static String requireSingleLineString(Object raw, String fieldName, int maxLength, TextBudget budget) {
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field '" + fieldName + "' must be a non-blank string");
        }
        rejectNullBytes(str, fieldName);
        String normalized = normalizeSingleLineText(str);
        if (normalized.isEmpty()) {
            throw new InvalidJobPayloadException("Payload field '" + fieldName + "' must be a non-blank string");
        }
        if (normalized.length() > maxLength) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + fieldName + "' exceeds maximum length of " + maxLength);
        }
        budget.consume(normalized.length());
        return normalized;
    }

    private static String formatSingleLineScalarValue(Object raw, String fieldName, int maxLength, TextBudget budget) {
        if (raw instanceof String s) {
            rejectNullBytes(s, fieldName);
            String normalized = normalizeSingleLineText(s);
            if (normalized.length() > maxLength) {
                throw new InvalidJobPayloadException(
                        "Payload field '" + fieldName + "' exceeds maximum length of " + maxLength);
            }
            budget.consume(normalized.length());
            return normalized;
        }
        if (raw instanceof Number || raw instanceof Boolean) {
            String str = String.valueOf(raw);
            budget.consume(str.length());
            return str;
        }
        throw new InvalidJobPayloadException(
                "Payload field '" + fieldName + "' must be a scalar value (string, number, boolean, or null)");
    }

    private static String normalizeSingleLineText(String value) {
        StringBuilder sb = new StringBuilder(value.length());
        boolean pendingSpace = false;
        for (int i = 0; i < value.length(); ) {
            int cp = value.codePointAt(i);
            int charCount = Character.charCount(cp);
            if (cp == '\r' || cp == '\n' || cp == '\t'
                    || cp == '\u2028' || cp == '\u2029'
                    || Character.isISOControl(cp)
                    || Character.isWhitespace(cp)) {
                if (!sb.isEmpty()) {
                    pendingSpace = true;
                }
            } else {
                if (pendingSpace) {
                    sb.append(' ');
                    pendingSpace = false;
                }
                sb.appendCodePoint(cp);
            }
            i += charCount;
        }
        return sb.toString();
    }

    private static String requireCleanString(Object raw, String fieldName, int maxLength, TextBudget budget) {
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field '" + fieldName + "' must be a non-blank string");
        }
        rejectNullBytes(str, fieldName);
        String trimmed = normalizeLineEndings(str).trim();
        if (trimmed.length() > maxLength) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + fieldName + "' exceeds maximum length of " + maxLength);
        }
        budget.consume(trimmed.length());
        return trimmed;
    }

    private static String optionalCleanString(
            Object raw,
            String fieldName,
            String defaultValue,
            int maxLength,
            TextBudget budget
    ) {
        if (raw == null) {
            return defaultValue;
        }
        return requireCleanString(raw, fieldName, maxLength, budget);
    }

    private static String requireMultilineString(Object raw, String fieldName, TextBudget budget) {
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field '" + fieldName + "' must be a non-blank string");
        }
        rejectNullBytes(str, fieldName);
        String normalized = normalizeLineEndings(str).trim();
        if (normalized.length() > MAX_TEXT_LENGTH) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + fieldName + "' exceeds maximum length of " + MAX_TEXT_LENGTH);
        }
        budget.consume(normalized.length());
        return normalized;
    }

    private static String optionalMultilineString(Object raw, String fieldName, TextBudget budget) {
        if (raw == null) {
            return null;
        }
        return requireMultilineString(raw, fieldName, budget);
    }

    private static String optionalFailureReason(Object raw) {
        if (raw == null) {
            return "Report generation failed";
        }
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException(
                    "Payload field 'failureReason' must be a non-blank string when provided");
        }
        return str.trim();
    }

    private static void rejectNullBytes(String value, String fieldName) {
        if (value.indexOf('\0') >= 0) {
            throw new InvalidJobPayloadException("Payload field '" + fieldName + "' must not contain null bytes");
        }
    }

    private static String normalizeLineEndings(String value) {
        return value.replace("\r\n", "\n").replace('\r', '\n');
    }

    private static List<String> splitParagraphs(String text) {
        String[] rawParts = text.split("\\n{2,}");
        List<String> paragraphs = new ArrayList<>(rawParts.length);
        for (String part : rawParts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                paragraphs.add(trimmed);
            }
        }
        return paragraphs.isEmpty() ? List.of(text) : paragraphs;
    }

    static String deriveDefaultTitle(String reportType) {
        String cleaned = reportType.replaceAll("[_-]+", " ").replaceAll("\\s+", " ").trim();
        if (cleaned.isEmpty()) {
            return "RunWeave Report";
        }
        String[] words = cleaned.split(" ");
        StringBuilder sb = new StringBuilder();
        for (String word : words) {
            if (word.isEmpty()) {
                continue;
            }
            if (!sb.isEmpty()) {
                sb.append(' ');
            }
            if (word.length() == 1) {
                sb.append(word.toUpperCase(Locale.ROOT));
            } else {
                sb.append(Character.toUpperCase(word.charAt(0)))
                        .append(word.substring(1).toLowerCase(Locale.ROOT));
            }
        }
        String titleBase = sb.toString();
        if (!titleBase.toLowerCase(Locale.ROOT).endsWith("report")) {
            titleBase += " Report";
        }
        return titleBase.length() > MAX_TITLE_LENGTH
                ? titleBase.substring(0, MAX_TITLE_LENGTH).trim()
                : titleBase;
    }

    private static final class TextBudget {
        private final int maxChars;
        private int used;
        private int tableCells;

        private TextBudget(int maxChars) {
            this.maxChars = maxChars;
        }

        private void consume(int chars) {
            used += chars;
            if (used > maxChars) {
                throw new InvalidJobPayloadException(
                        "Report payload text exceeds maximum permitted size of " + maxChars + " characters");
            }
        }

        private void consumeTableCell() {
            tableCells++;
            if (tableCells > MAX_TOTAL_TABLE_CELLS) {
                throw new InvalidJobPayloadException(
                        "Report payload table cells exceed maximum permitted total of " + MAX_TOTAL_TABLE_CELLS);
            }
        }
    }
}
