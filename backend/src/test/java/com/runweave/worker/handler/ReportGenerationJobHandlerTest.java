package com.runweave.worker.handler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.artifact.Artifact;
import com.runweave.artifact.ArtifactRepository;
import com.runweave.artifact.ArtifactService;
import com.runweave.artifact.ArtifactStorageProperties;
import com.runweave.common.domain.ArtifactStatus;
import com.runweave.job.JobRepository;
import com.runweave.worker.JobLogService;
import com.runweave.worker.handler.report.CorporatePdfReportRenderer;
import com.runweave.worker.handler.report.ReportDocument;
import com.runweave.worker.handler.report.ReportPayloadParser;
import com.runweave.worker.handler.report.ReportSectionType;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.apache.pdfbox.text.TextPosition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ReportGenerationJobHandlerTest {

    @TempDir
    Path tempArtifactsDir;

    private JobLogService jobLogService;
    private ArtifactRepository artifactRepository;
    private ArtifactService artifactService;
    private ObjectMapper objectMapper;
    private ReportGenerationJobHandler handler;

    @BeforeEach
    void setUp() {
        jobLogService = mock(JobLogService.class);
        artifactRepository = mock(ArtifactRepository.class);
        when(artifactRepository.saveAndFlush(any(Artifact.class))).thenAnswer(inv -> {
            Artifact source = inv.getArgument(0);
            Artifact spyArtifact = spy(source);
            when(spyArtifact.getId()).thenReturn(UUID.randomUUID());
            return spyArtifact;
        });
        ArtifactStorageProperties properties = new ArtifactStorageProperties(
                tempArtifactsDir.toString(), Duration.ofHours(1), Duration.ofHours(24), 300_000L);
        artifactService = spy(new ArtifactService(artifactRepository, mock(JobRepository.class), properties));
        objectMapper = new ObjectMapper();
        handler = new ReportGenerationJobHandler(jobLogService, artifactService, objectMapper);
    }

    @Test
    void generatesValidCorporatePdfWithBrandingMetadataTablesParagraphsMetricsUnicodeAndPageNumbering()
            throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("reportType", "daily-reconciliation");
        payload.put("title", "Daily Settlement & Reconciliation Report — Europe (€)");
        payload.put("companyName", "RunWeave");
        payload.put("confidentiality", "CONFIDENTIAL");
        payload.put("metadata", Map.of("Department", "Treasury Ops", "Region", "EMEA — Zürich"));
        payload.put("sections", List.of(
                Map.of(
                        "name", "Executive Summary",
                        "type", "TEXT",
                        "content", "Summary supplied by producer for Café & Zürich ledger checks → €1,250.00 settled."
                ),
                Map.of(
                        "name", "Key Settlement Metrics",
                        "type", "METRICS",
                        "metrics", List.of(
                                Map.of("label", "Total Batches", "value", 42, "status", "Verified"),
                                Map.of("label", "Discrepancy Rate", "value", "0.00%", "status", "Within threshold"),
                                Map.of("label", "Volume", "value", "€1.25M", "unit", "EUR")
                        )
                ),
                Map.of(
                        "name", "Reconciliation Details",
                        "type", "TABLE",
                        "columns", List.of("Category", "Status", "Description"),
                        "rows", List.of(
                                List.of("Summary", "Generated", "Primary settlement ledger verification"),
                                List.of("Exceptions", "Generated", "Cross-border exception review — Résumé €"),
                                List.of("Settlement", "Generated", "")
                        )
                ),
                Map.of(
                        "name", "Observations",
                        "type", "TEXT",
                        "content", "All regional clearing windows closed on schedule without manual intervention."
                ),
                Map.of(
                        "name", "Conclusions & Recommendations",
                        "type", "TEXT",
                        "content", "Maintain current automated reconciliation cadence and audit archiving."
                )
        ));

        JobExecutionContext ctx = new JobExecutionContext(jobId, executionId, 1, payload);
        JobExecutionResult result = handler.execute(ctx);

        assertThat(result.success()).isTrue();
        assertThat(result.resultSummary())
                .containsEntry("format", "PDF")
                .containsEntry("contentType", "application/pdf")
                .containsEntry("reportType", "daily-reconciliation")
                .containsEntry("title", "Daily Settlement & Reconciliation Report — Europe (€)")
                .containsEntry("sectionsGenerated", 5)
                .containsKeys("artifactId", "artifactName", "fileSize", "sha256Checksum")
                .doesNotContainKey("downloadUrl")
                .doesNotContainKey("downloadLink");

        String artifactName = (String) result.resultSummary().get("artifactName");
        assertThat(artifactName).endsWith("-" + executionId + ".pdf");

        Artifact persisted = verifyAndCaptureSingleArtifact(jobId, executionId);
        assertThat(persisted.getStatus()).isEqualTo(ArtifactStatus.STAGED);
        assertThat(persisted.getContentType()).isEqualTo("application/pdf");
        assertThat(persisted.getFormat()).isEqualTo("PDF");

        byte[] pdfBytes = Files.readAllBytes(tempArtifactsDir.resolve(persisted.getStorageKey()));
        assertThat(new String(pdfBytes, 0, 5, StandardCharsets.US_ASCII)).isEqualTo("%PDF-");
        assertThat(persisted.getFileSize()).isEqualTo(pdfBytes.length);
        String expectedSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(pdfBytes));
        assertThat(persisted.getSha256Checksum()).isEqualTo(expectedSha);

        try (PDDocument parsedPdf = Loader.loadPDF(pdfBytes)) {
            assertThat(parsedPdf.getNumberOfPages()).isGreaterThanOrEqualTo(1);
            assertThat(parsedPdf.getDocumentInformation().getTitle())
                    .isEqualTo("Daily Settlement & Reconciliation Report — Europe (€)");
            assertThat(parsedPdf.getDocumentInformation().getAuthor()).isEqualTo("RunWeave");

            String fullText = new PDFTextStripper().getText(parsedPdf);
            String normalizedText = fullText.replaceAll("\\s+", " ");
            assertThat(fullText).contains("RUNWEAVE");
            assertThat(normalizedText).contains("Daily Settlement & Reconciliation Report — Europe (€)");
            assertThat(normalizedText).contains("daily-reconciliation");
            assertThat(normalizedText).contains("CONFIDENTIAL");
            assertThat(normalizedText).contains("Treasury Ops");
            assertThat(normalizedText).contains("EMEA — Zürich");
            assertThat(normalizedText).contains("Executive Summary");
            assertThat(normalizedText).contains("Café & Zürich ledger checks → €1,250.00 settled.");
            assertThat(normalizedText).contains("Key Settlement Metrics");
            assertThat(normalizedText).contains("Reconciliation Details");
            assertThat(normalizedText).contains("Category");
            assertThat(normalizedText).contains("Description");
            assertThat(normalizedText).contains("Cross-border exception review — Résumé €");
            assertThat(normalizedText).contains("Observations");
            assertThat(normalizedText).contains("Conclusions & Recommendations");
            assertThat(normalizedText).contains(jobId.toString());
            assertThat(normalizedText).contains(executionId.toString());
            assertThat(normalizedText).contains("Page 1 of " + parsedPdf.getNumberOfPages());
        }
    }

    @Test
    void generatesMultiPagePdfWithRepeatingTableHeadersAndCorrectPageNumberingAcrossEveryPage()
            throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();

        List<List<Object>> manyRows = new ArrayList<>();
        for (int i = 1; i <= 85; i++) {
            manyRows.add(List.of(
                    "TXN-" + String.format("%04d", i),
                    i % 5 == 0 ? "REVIEW" : "SETTLED",
                    "Automated clearing entry #" + i + " across multi-page ledger verification with wrapped descriptive notes."
            ));
        }

        StringBuilder longParagraph = new StringBuilder();
        for (int i = 1; i <= 35; i++) {
            longParagraph.append("Paragraph segment ").append(i)
                    .append(": Operational telemetry indicates deterministic execution flow without fabrication. ");
        }

        JobExecutionContext ctx = new JobExecutionContext(
                jobId,
                executionId,
                1,
                Map.of(
                        "reportType", "multi-page-ledger",
                        "format", "PDF",
                        "sections", List.of(
                                Map.of(
                                        "name", "Detailed Ledger Entries",
                                        "type", "TABLE",
                                        "columns", List.of("Reference", "Status", "Operational Notes"),
                                        "rows", manyRows
                                ),
                                Map.of(
                                        "name", "Extended Narrative Analysis",
                                        "type", "TEXT",
                                        "content", longParagraph.toString()
                                )
                        )
                )
        );

        JobExecutionResult result = handler.execute(ctx);
        assertThat(result.success()).isTrue();

        Artifact persisted = verifyAndCaptureSingleArtifact(jobId, executionId);
        byte[] pdfBytes = Files.readAllBytes(tempArtifactsDir.resolve(persisted.getStorageKey()));

        try (PDDocument parsedPdf = Loader.loadPDF(pdfBytes)) {
            int totalPages = parsedPdf.getNumberOfPages();
            assertThat(totalPages).isGreaterThanOrEqualTo(3);

            PDFTextStripper stripper = new PDFTextStripper();
            for (int page = 1; page <= totalPages; page++) {
                stripper.setStartPage(page);
                stripper.setEndPage(page);
                String pageText = stripper.getText(parsedPdf);
                assertThat(pageText).contains("Page " + page + " of " + totalPages);
                if (page == 1 || page == 2) {
                    // Repeating table header must appear on continuation pages of the multi-page table
                    assertThat(pageText).contains("Reference").contains("Operational Notes");
                }
            }

            // Since no executiveSummary was provided, fallback text must be explicit and non-fabricated
            stripper.setStartPage(1);
            stripper.setEndPage(1);
            assertThat(stripper.getText(parsedPdf)).contains(ReportPayloadParser.MISSING_SUMMARY_MESSAGE);
        }
    }

    @Test
    void handlesUnencodableUnicodeCodepointsInPdfWithoutCrashing() throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        JobExecutionContext ctx = new JobExecutionContext(
                jobId,
                executionId,
                1,
                Map.of(
                        "reportType", "unicode-fallback",
                        "format", "PDF",
                        "sections", List.of("Café — 日本語 📊")
                )
        );

        JobExecutionResult result = handler.execute(ctx);
        assertThat(result.success()).isTrue();

        Artifact persisted = verifyAndCaptureSingleArtifact(jobId, executionId);
        byte[] pdfBytes = Files.readAllBytes(tempArtifactsDir.resolve(persisted.getStorageKey()));
        try (PDDocument parsedPdf = Loader.loadPDF(pdfBytes)) {
            assertThat(parsedPdf.getNumberOfPages()).isGreaterThanOrEqualTo(1);
            assertThat(new PDFTextStripper().getText(parsedPdf)).contains("Café —");
        }
    }

    @Test
    void generatesValidUtf8CsvWithHeaderAndEscapesCommasQuotesLineBreaksEmptyValuesAndUnicode() throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        String reportType = "Q4 \"Audit\", Summary\nRéconciliation 日本語";
        List<String> sections = List.of(
                "Revenue, Gross",
                "Notes \"Quoted\"",
                "Line1\nLine2\r\nLine3",
                "Unicode — Café 日本語 📊"
        );

        JobExecutionContext ctx = new JobExecutionContext(
                jobId,
                executionId,
                2,
                Map.of("reportType", reportType, "format", "CSV", "sections", sections)
        );

        JobExecutionResult result = handler.execute(ctx);
        assertThat(result.success()).isTrue();
        assertThat(result.resultSummary())
                .containsEntry("format", "CSV")
                .containsEntry("contentType", "text/csv")
                .containsEntry("reportType", reportType)
                .containsEntry("sectionsGenerated", 4)
                .containsKeys("artifactId", "artifactName", "fileSize", "sha256Checksum")
                .doesNotContainKey("downloadUrl")
                .doesNotContainKey("downloadLink");

        String artifactName = (String) result.resultSummary().get("artifactName");
        assertThat(artifactName).endsWith("-" + executionId + ".csv");

        Artifact persisted = verifyAndCaptureSingleArtifact(jobId, executionId);
        assertThat(persisted.getStatus()).isEqualTo(ArtifactStatus.STAGED);
        assertThat(persisted.getContentType()).isEqualTo("text/csv");

        Path storedFile = tempArtifactsDir.resolve(persisted.getStorageKey());
        String csv = Files.readString(storedFile, StandardCharsets.UTF_8);

        List<List<String>> parsed = parseCsv(csv);
        assertThat(parsed).hasSize(5);
        assertThat(parsed.getFirst()).containsExactly(
                "job_id", "execution_id", "attempt_number", "report_type",
                "format", "section_index", "section_name", "status");

        for (int i = 0; i < sections.size(); i++) {
            assertThat(parsed.get(i + 1)).containsExactly(
                    jobId.toString(),
                    executionId.toString(),
                    "2",
                    reportType,
                    "CSV",
                    Integer.toString(i + 1),
                    sections.get(i).replace("\r\n", "\n"),
                    "GENERATED"
            );
        }

        assertThat(ReportGenerationJobHandler.escapeCsvField(null)).isEmpty();
        assertThat(ReportGenerationJobHandler.escapeCsvField("")).isEmpty();
        assertThat(ReportGenerationJobHandler.escapeCsvField("Line1\r\nLine2"))
                .isEqualTo("\"Line1\r\nLine2\"");
        assertThat(ReportGenerationJobHandler.formatCsvRow(Arrays.asList("a", "", null, "b,c")))
                .isEqualTo("a,,,\"b,c\"");
    }

    @Test
    void generatesValidUtf8JsonWithMetadataAndStructuredSectionsUsingConfiguredObjectMapper() throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        JobExecutionContext ctx = new JobExecutionContext(
                jobId,
                executionId,
                1,
                Map.of(
                        "reportType", "Ledger Export — 日本語",
                        "format", "json",
                        "title", "Custom JSON Title",
                        "sections", List.of("Overview", "Details")
                )
        );

        JobExecutionResult result = handler.execute(ctx);
        assertThat(result.success()).isTrue();
        assertThat(result.resultSummary())
                .containsEntry("format", "JSON")
                .containsEntry("contentType", "application/json")
                .containsEntry("title", "Custom JSON Title")
                .containsEntry("sectionsGenerated", 2)
                .containsKeys("artifactId", "artifactName", "fileSize", "sha256Checksum");
        assertThat(result.resultSummary().values().stream().map(String::valueOf))
                .noneMatch(v -> v.contains("/download"));

        Artifact persisted = verifyAndCaptureSingleArtifact(jobId, executionId);
        byte[] jsonBytes = Files.readAllBytes(tempArtifactsDir.resolve(persisted.getStorageKey()));
        Map<String, Object> parsed = objectMapper.readValue(jsonBytes, new TypeReference<>() {});

        assertThat(parsed).containsKeys("metadata", "executiveSummary", "sections");
        @SuppressWarnings("unchecked")
        Map<String, Object> metadata = (Map<String, Object>) parsed.get("metadata");
        assertThat(metadata)
                .containsEntry("jobId", jobId.toString())
                .containsEntry("executionId", executionId.toString())
                .containsEntry("attemptNumber", 1)
                .containsEntry("reportType", "Ledger Export — 日本語")
                .containsEntry("format", "JSON")
                .containsEntry("title", "Custom JSON Title")
                .containsEntry("sectionCount", 2);

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> parsedSections = (List<Map<String, Object>>) parsed.get("sections");
        assertThat(parsedSections).hasSize(2);
        assertThat(parsedSections.get(0)).containsEntry("index", 1).containsEntry("name", "Overview").containsEntry("status", "GENERATED");
        assertThat(parsedSections.get(1)).containsEntry("index", 2).containsEntry("name", "Details").containsEntry("status", "GENERATED");
    }

    @Test
    void handlesJsonSerializationAndPdfRenderingFailuresWithoutStagingArtifact() throws Exception {
        ObjectMapper failingMapper = mock(ObjectMapper.class);
        when(failingMapper.writeValueAsBytes(any())).thenThrow(new JsonProcessingException("Serializer failure") {});
        ReportGenerationJobHandler failingJsonHandler = new ReportGenerationJobHandler(
                jobLogService, artifactService, failingMapper);

        JobExecutionContext jsonCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "JSON")
        );

        JobExecutionResult jsonResult = failingJsonHandler.execute(jsonCtx);
        assertThat(jsonResult.success()).isFalse();
        assertThat(jsonResult.retryable()).isFalse();
        assertThat(jsonResult.errorMessage()).contains("Failed to serialize JSON report");
        assertThat(jsonResult.resultSummary()).isEmpty();

        // Invalid/corrupted PDF output from renderer is never staged
        CorporatePdfReportRenderer invalidPdfRenderer = new CorporatePdfReportRenderer() {
            @Override
            public byte[] render(
                    com.runweave.worker.handler.report.ReportDocument document,
                    CancellationChecker cancellationChecker
            ) {
                return "NOT_A_PDF".getBytes(StandardCharsets.UTF_8);
            }
        };
        ReportGenerationJobHandler invalidPdfHandler = new ReportGenerationJobHandler(
                jobLogService, artifactService, objectMapper, invalidPdfRenderer);
        JobExecutionContext pdfCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "PDF")
        );
        assertThatThrownBy(() -> invalidPdfHandler.execute(pdfCtx))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("%PDF-");

        verify(artifactService, never()).stageArtifact(any(), any(), any(), any(), any(), any());
        verify(artifactRepository, never()).saveAndFlush(any());
    }

    @Test
    void rejectsUnsupportedFormatsEmptyMalformedSectionsAndInvalidTableStructures() {
        List<Map<String, Object>> invalidPayloads = List.of(
                // Missing/invalid reportType & formats
                Map.of("format", "PDF"),
                Map.of("reportType", "   ", "format", "PDF"),
                Map.of("reportType", 123, "format", "PDF"),
                Map.of("reportType", "bad\0type", "format", "PDF"),
                Map.of("reportType", "Daily", "format", ""),
                Map.of("reportType", "Daily", "format", 42),
                Map.of("reportType", "Daily", "format", "XML"),
                Map.of("reportType", "Daily", "format", "XLSX"),
                // Invalid section counts / lists
                Map.of("reportType", "Daily", "format", "PDF", "sections", 0),
                Map.of("reportType", "Daily", "format", "PDF", "sections", 51),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of()),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of("ok", " ")),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of("bad\0sec")),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of("mix", Map.of("name", "x", "type", "TEXT", "content", "y"))),
                // Invalid structured section definitions
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("type", "TEXT", "content", "no name"))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "S1", "content", "missing type"))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "S1", "type", "CHART", "content", "bad type"))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Empty Text", "type", "TEXT", "content", "   "))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Missing Text", "type", "TEXT"))),
                // Invalid table structures
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Table", "type", "TABLE", "rows", List.of()))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Table", "type", "TABLE", "columns", List.of(), "rows", List.of()))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Table", "type", "TABLE", "columns", List.of("Col1", " "), "rows", List.of()))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Table", "type", "TABLE", "columns", List.of("Col1", "Col2")))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Table", "type", "TABLE", "columns", List.of("Col1", "Col2"), "rows", List.of(List.of("only-one"))))),
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Table", "type", "TABLE", "columns", List.of("Col1"), "rows", List.of(List.of(Map.of("nested", "invalid")))))),
                // Invalid metrics & control options
                Map.of("reportType", "Daily", "format", "PDF", "sections", List.of(Map.of("name", "Bad Metrics", "type", "METRICS", "metrics", List.of()))),
                Map.of("reportType", "Daily", "format", "PDF", "simulateFailure", "yes"),
                Map.of("reportType", "Daily", "format", "PDF", "simulateStepDelayMs", -1)
        );

        for (Map<String, Object> badPayload : invalidPayloads) {
            JobExecutionContext badCtx = new JobExecutionContext(
                    UUID.randomUUID(), UUID.randomUUID(), 1, badPayload);
            assertThatThrownBy(() -> handler.execute(badCtx))
                    .as("Expected InvalidJobPayloadException for payload=%s", badPayload)
                    .isInstanceOf(InvalidJobPayloadException.class);
        }

        verify(artifactService, never()).stageArtifact(any(), any(), any(), any(), any(), any());
    }

    @Test
    void respectsExecutionControlCancellationDuringRenderingDeadlineAndThreadInterruptionWithoutStagingArtifact()
            throws Exception {
        // 1. Pre-cancelled ExecutionControl
        ExecutionControl cancelledControl = ExecutionControl.unbounded();
        cancelledControl.cancel();
        JobExecutionContext cancelledCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "PDF"),
                cancelledControl
        );
        assertThatThrownBy(() -> handler.execute(cancelledCtx))
                .isInstanceOf(InterruptedException.class);

        // 2. Expired ExecutionControl deadline
        ExecutionControl expiredControl = ExecutionControl.withDeadlineNanos(System.nanoTime() - 1_000_000L);
        JobExecutionContext expiredCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "JSON"),
                expiredControl
        );
        assertThatThrownBy(() -> handler.execute(expiredCtx))
                .isInstanceOf(InterruptedException.class);

        // 3. Cancellation triggered mid-PDF rendering via CancellationChecker callback
        ExecutionControl midRenderControl = ExecutionControl.unbounded();
        AtomicInteger checks = new AtomicInteger();
        CorporatePdfReportRenderer renderer = new CorporatePdfReportRenderer();
        JobExecutionContext midRenderCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "PDF", "sections", 5),
                midRenderControl
        );
        ReportPayloadParser.ParsedReportRequest req = ReportPayloadParser.parse(midRenderCtx, java.time.Instant.now());
        assertThatThrownBy(() -> renderer.render(req.document(), () -> {
            if (checks.incrementAndGet() == 3) {
                midRenderControl.cancel();
                throw new InterruptedException("Cancelled mid-render");
            }
        })).isInstanceOf(InterruptedException.class);

        // 4. Cancellation triggered asynchronously during section delay
        ExecutionControl midRunControl = ExecutionControl.unbounded();
        JobExecutionContext slowCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "PDF", "simulateStepDelayMs", 3000),
                midRunControl
        );
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            started.countDown();
            try {
                handler.execute(slowCtx);
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        worker.start();
        assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);
        midRunControl.cancel();
        worker.join(3000);
        assertThat(thrown.get()).isInstanceOf(InterruptedException.class);

        // 5. Thread interruption preserves interrupt status
        ExecutionControl interruptControl = ExecutionControl.unbounded();
        JobExecutionContext delayedCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "PDF", "simulateStepDelayMs", 3000),
                interruptControl
        );
        CountDownLatch interruptStarted = new CountDownLatch(1);
        AtomicReference<Throwable> interruptThrown = new AtomicReference<>();
        AtomicBoolean interruptFlagPreserved = new AtomicBoolean(false);
        Thread interruptThread = new Thread(() -> {
            interruptStarted.countDown();
            try {
                handler.execute(delayedCtx);
            } catch (InterruptedException e) {
                interruptThrown.set(e);
                interruptFlagPreserved.set(Thread.currentThread().isInterrupted());
            }
        });
        interruptThread.start();
        assertThat(interruptStarted.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);
        interruptThread.interrupt();
        interruptThread.join(3000);
        assertThat(interruptThrown.get()).isInstanceOf(InterruptedException.class);
        assertThat(interruptFlagPreserved.get()).isTrue();

        verify(artifactService, never()).stageArtifact(any(), any(), any(), any(), any(), any());
    }

    @Test
    void unicodeReportTypeProducesSafeUniqueFilenamePreservingPdfExtension() throws Exception {
        UUID executionId = UUID.randomUUID();
        JobExecutionContext ctx = new JobExecutionContext(
                UUID.randomUUID(),
                executionId,
                1,
                Map.of("reportType", "日本語レポート")
        );

        JobExecutionResult result = handler.execute(ctx);
        assertThat(result.success()).isTrue();
        assertThat(result.resultSummary())
                .containsEntry("format", "PDF")
                .containsEntry("artifactName", "report-report-" + executionId + ".pdf");
    }

    @Test
    void structuredCsvAndJsonReportsPreserveMetadataSummaryParagraphsTableCellsAndMetrics() throws Exception {
        Map<String, Object> richPayload = new LinkedHashMap<>();
        richPayload.put("reportType", "ops-kpi-audit");
        richPayload.put("title", "Quarterly Operations & KPI Audit");
        richPayload.put("companyName", "RunWeave");
        richPayload.put("confidentiality", "INTERNAL");
        richPayload.put("metadata", Map.of("Region", "EMEA"));
        richPayload.put("executiveSummary", "Executive summary provided by producer.");
        richPayload.put("sections", List.of(
                Map.of(
                        "name", "Key Metrics",
                        "type", "METRICS",
                        "metrics", List.of(
                                Map.of("label", "Volume", "value", "1.25M", "unit", "EUR", "status", "Verified"),
                                Map.of("label", "Exceptions", "value", 0, "status", "Clean")
                        )
                ),
                Map.of(
                        "name", "Ledger Breakdown",
                        "type", "TABLE",
                        "columns", List.of("Account", "Status", "Notes"),
                        "rows", List.of(
                                List.of("Core, EU", "Balanced", "Café — \"ok\""),
                                List.of("Settlement", "Balanced", "")
                        )
                ),
                Map.of(
                        "name", "Conclusions",
                        "type", "TEXT",
                        "paragraphs", List.of("First conclusion paragraph.", "Second conclusion paragraph.")
                )
        ));

        // 1. Structured CSV preserves every section's data in rectangular UTF-8 rows
        UUID csvJobId = UUID.randomUUID();
        UUID csvExecId = UUID.randomUUID();
        Map<String, Object> csvPayload = new LinkedHashMap<>(richPayload);
        csvPayload.put("format", "CSV");
        JobExecutionResult csvResult = handler.execute(new JobExecutionContext(csvJobId, csvExecId, 1, csvPayload));
        assertThat(csvResult.success()).isTrue();

        Artifact csvArtifact = verifyAndCaptureSingleArtifact(csvJobId, csvExecId);
        String csvText = Files.readString(tempArtifactsDir.resolve(csvArtifact.getStorageKey()), StandardCharsets.UTF_8);
        List<List<String>> csvRows = parseCsv(csvText);
        assertThat(csvRows.getFirst()).containsExactly(
                "job_id", "execution_id", "attempt_number", "report_type", "format",
                "section_index", "section_name", "status",
                "section_type", "entry_kind", "item_key", "item_value", "item_unit"
        );
        assertThat(csvRows).allMatch(row -> row.size() == 13);
        assertThat(csvText).contains("Executive summary provided by producer.");
        assertThat(csvText).contains("Volume", "1.25M", "EUR", "Verified");
        assertThat(csvText).contains("\"Core, EU\"", "\"Café — \"\"ok\"\"\"");
        assertThat(csvText).contains("First conclusion paragraph.", "Second conclusion paragraph.");

        // 2. Structured JSON preserves metadata, metrics (label/value/unit/status), table, and text paragraphs
        UUID jsonJobId = UUID.randomUUID();
        UUID jsonExecId = UUID.randomUUID();
        Map<String, Object> jsonPayload = new LinkedHashMap<>(richPayload);
        jsonPayload.put("format", "JSON");
        JobExecutionResult jsonResult = handler.execute(new JobExecutionContext(jsonJobId, jsonExecId, 1, jsonPayload));
        assertThat(jsonResult.success()).isTrue();

        var captor = org.mockito.ArgumentCaptor.forClass(Artifact.class);
        verify(artifactRepository, org.mockito.Mockito.times(2)).saveAndFlush(captor.capture());
        Artifact jsonArtifact = captor.getValue();
        byte[] jsonBytes = Files.readAllBytes(tempArtifactsDir.resolve(jsonArtifact.getStorageKey()));
        Map<String, Object> parsedJson = objectMapper.readValue(jsonBytes, new TypeReference<>() {});

        assertThat(parsedJson).containsEntry("executiveSummary", "Executive summary provided by producer.");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> jsonSections = (List<Map<String, Object>>) parsedJson.get("sections");
        assertThat(jsonSections).hasSize(3);
        assertThat(jsonSections.get(0)).containsEntry("type", "METRICS");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> metricsOut = (List<Map<String, Object>>) jsonSections.get(0).get("metrics");
        assertThat(metricsOut.get(0))
                .containsEntry("label", "Volume")
                .containsEntry("value", "1.25M")
                .containsEntry("unit", "EUR")
                .containsEntry("status", "Verified");
        assertThat(jsonSections.get(1))
                .containsEntry("type", "TABLE")
                .containsEntry("columns", List.of("Account", "Status", "Notes"));
        assertThat(jsonSections.get(2))
                .containsEntry("type", "TEXT")
                .containsEntry("paragraphs", List.of("First conclusion paragraph.", "Second conclusion paragraph."));
    }

    @Test
    void rejectsEmptyCellTableAmplificationBeyondCellBudget() {
        List<String> cols = List.of("C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10", "C11", "C12");
        List<List<String>> rows = new ArrayList<>(500);
        List<String> emptyRow = Arrays.asList("", "", "", "", "", "", "", "", "", "", "", "");
        for (int r = 0; r < 500; r++) {
            rows.add(emptyRow);
        }
        // 3 * 500 * 12 = 18,000 cells > MAX_TOTAL_TABLE_CELLS (15,000)
        List<Map<String, Object>> sections = List.of(
                Map.of("name", "T1", "type", "TABLE", "columns", cols, "rows", rows),
                Map.of("name", "T2", "type", "TABLE", "columns", cols, "rows", rows),
                Map.of("name", "T3", "type", "TABLE", "columns", cols, "rows", rows)
        );
        JobExecutionContext ctx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "amplification", "format", "PDF", "sections", sections));

        assertThatThrownBy(() -> handler.execute(ctx))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("table cells");
    }

    @Test
    void neutralizesCsvFormulaTriggersAcrossAllFieldsWhilePreservingNegativeNumbersQuotingJsonAndPdf()
            throws Exception {
        // 1. Unit-level escaping & formula neutralization edge cases
        assertThat(ReportGenerationJobHandler.escapeCsvField("=SUM(1,2)")).isEqualTo("\"'=SUM(1,2)\"");
        assertThat(ReportGenerationJobHandler.escapeCsvField("+cmd|'/C calc'!A0")).isEqualTo("'+cmd|'/C calc'!A0");
        assertThat(ReportGenerationJobHandler.escapeCsvField("-2+3")).isEqualTo("'-2+3");
        assertThat(ReportGenerationJobHandler.escapeCsvField("@SUM(A1:A2)")).isEqualTo("'@SUM(A1:A2)");
        assertThat(ReportGenerationJobHandler.escapeCsvField("   =1+1")).isEqualTo("'   =1+1");
        assertThat(ReportGenerationJobHandler.escapeCsvField(" -42")).isEqualTo("' -42");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\t=1+1")).isEqualTo("'\t=1+1");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\tplain")).isEqualTo("'\tplain");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\r=1+1")).isEqualTo("\"'\r=1+1\"");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\n=1+1")).isEqualTo("\"'\n=1+1\"");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\r\n@SUM(1)")).isEqualTo("\"'\r\n@SUM(1)\"");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\u0007=1+1")).isEqualTo("'\u0007=1+1");
        assertThat(ReportGenerationJobHandler.escapeCsvField("\u00A0+1+1")).isEqualTo("'\u00A0+1+1");
        assertThat(ReportGenerationJobHandler.escapeCsvField("=HYPERLINK(\"https://evil.example\",\"click\")"))
                .isEqualTo("\"'=HYPERLINK(\"\"https://evil.example\"\",\"\"click\"\")\"");

        // Ordinary negative decimals and harmless multiline text remain unprefixed
        assertThat(ReportGenerationJobHandler.escapeCsvField("-42")).isEqualTo("-42");
        assertThat(ReportGenerationJobHandler.escapeCsvField("-123.45")).isEqualTo("-123.45");
        assertThat(ReportGenerationJobHandler.escapeCsvField("Line1\r\nLine2")).isEqualTo("\"Line1\r\nLine2\"");

        // 2. Legacy CSV layout neutralizes untrusted reportType & section names
        UUID legacyJobId = UUID.randomUUID();
        UUID legacyExecId = UUID.randomUUID();
        JobExecutionResult legacyRes = handler.execute(new JobExecutionContext(
                legacyJobId, legacyExecId, 1,
                Map.of(
                        "reportType", "=LEGACY()",
                        "format", "CSV",
                        "sections", List.of("+Summary", "\t-Details")
                )
        ));
        assertThat(legacyRes.success()).isTrue();

        // 3. Structured CSV layout neutralizes every user-controlled field while preserving -42 / -12.5
        Map<String, Object> structuredPayload = new LinkedHashMap<>();
        structuredPayload.put("reportType", "=1+1");
        structuredPayload.put("format", "CSV");
        structuredPayload.put("title", "+TitleFormula");
        structuredPayload.put("companyName", "@CompanyFormula");
        structuredPayload.put("confidentiality", "-ConfFormula");
        structuredPayload.put("status", "=StatusFormula");
        structuredPayload.put("metadata", Map.of("=MetaKey", "@MetaVal,quoted"));
        structuredPayload.put("executiveSummary", "\t=ExecSummary\nNextLine");
        structuredPayload.put("sections", List.of(
                Map.of(
                        "name", " =TextSec",
                        "type", "TEXT",
                        "paragraphs", List.of("\n=ParaFormula", "Normal paragraph — Café")
                ),
                Map.of(
                        "name", "+TableSec",
                        "type", "TABLE",
                        "columns", List.of("=Header1", "Amount"),
                        "rows", List.of(
                                List.of("=HYPERLINK(\"https://x\",\"y\")", -42),
                                List.of("\r+CRFormula", "-12.5"),
                                List.of("-2+3+cmd|'/C calc'!A0", "ok")
                        )
                ),
                Map.of(
                        "name", "@MetricsSec",
                        "type", "METRICS",
                        "metrics", List.of(
                                Map.of("label", "=MetricLabel", "value", "@MetricVal", "unit", "+Unit", "status", "-Status"),
                                Map.of("label", "Variance", "value", -15.25, "unit", "USD", "status", "OK")
                        )
                )
        ));

        UUID csvJobId = UUID.randomUUID();
        UUID csvExecId = UUID.randomUUID();
        JobExecutionResult csvRes = handler.execute(new JobExecutionContext(csvJobId, csvExecId, 1, structuredPayload));
        assertThat(csvRes.success()).isTrue();

        // 4. Same document in JSON (and clean single-line formula prefixes in PDF) must NOT gain CSV quote prefixes
        Map<String, Object> jsonPayload = new LinkedHashMap<>(structuredPayload);
        jsonPayload.put("format", "JSON");
        UUID jsonExecId = UUID.randomUUID();
        assertThat(handler.execute(new JobExecutionContext(csvJobId, jsonExecId, 2, jsonPayload)).success()).isTrue();

        Map<String, Object> pdfPayload = new LinkedHashMap<>(structuredPayload);
        pdfPayload.put("format", "PDF");
        pdfPayload.put("sections", List.of(
                Map.of("name", "=TextSec", "type", "TEXT", "paragraphs", List.of("=ParaFormula")),
                Map.of("name", "+TableSec", "type", "TABLE",
                        "columns", List.of("=Header1", "Amount"),
                        "rows", List.of(List.of("=HYPERLINK(\"https://x\",\"y\")", -42))),
                Map.of("name", "@MetricsSec", "type", "METRICS",
                        "metrics", List.of(Map.of("label", "=MetricLabel", "value", "@MetricVal")))
        ));
        UUID pdfExecId = UUID.randomUUID();
        assertThat(handler.execute(new JobExecutionContext(csvJobId, pdfExecId, 3, pdfPayload)).success()).isTrue();

        var captor = org.mockito.ArgumentCaptor.forClass(Artifact.class);
        verify(artifactRepository, org.mockito.Mockito.times(4)).saveAndFlush(captor.capture());
        List<Artifact> artifacts = captor.getAllValues();

        String legacyCsv = Files.readString(tempArtifactsDir.resolve(artifacts.get(0).getStorageKey()), StandardCharsets.UTF_8);
        List<List<String>> legacyRows = parseCsv(legacyCsv);
        assertThat(legacyRows).hasSize(3);
        assertThat(legacyRows.get(1).get(3)).isEqualTo("'=LEGACY()");
        assertThat(legacyRows.get(1).get(6)).isEqualTo("'+Summary");
        assertThat(legacyRows.get(2).get(6)).isEqualTo("'-Details"); // trim() in optional/clean section name strips leading \t, leaving '-'

        String structuredCsv = Files.readString(tempArtifactsDir.resolve(artifacts.get(1).getStorageKey()), StandardCharsets.UTF_8);
        List<List<String>> csvRows = parseCsv(structuredCsv);
        assertThat(csvRows).allMatch(row -> row.size() == 13);

        // Verify parsed cell values start with '\'' for all dangerous triggers, while ordinary negatives stay untouched
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(3)).isEqualTo("'=1+1"); // report_type
            assertThat(row.get(7)).isEqualTo("'=StatusFormula"); // report status
            assertThat(row.get(10)).isEqualTo("title");
            assertThat(row.get(11)).isEqualTo("'+TitleFormula");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(10)).isEqualTo("companyName");
            assertThat(row.get(11)).isEqualTo("'@CompanyFormula");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(10)).isEqualTo("confidentiality");
            assertThat(row.get(11)).isEqualTo("'-ConfFormula");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(10)).isEqualTo("'=MetaKey");
            assertThat(row.get(11)).isEqualTo("'@MetaVal,quoted");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("EXECUTIVE_SUMMARY");
            assertThat(row.get(11)).isEqualTo("'=ExecSummary\nNextLine");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(6)).isEqualTo("'=TextSec"); // trimmed leading space in section name -> '=' -> neutralized
            assertThat(row.get(9)).isEqualTo("PARAGRAPH");
            assertThat(row.get(11)).isEqualTo("'=ParaFormula");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(6)).isEqualTo("'+TableSec");
            assertThat(row.get(9)).isEqualTo("TABLE_COLUMN");
            assertThat(row.get(11)).isEqualTo("'=Header1");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("TABLE_CELL");
            assertThat(row.get(11)).isEqualTo("'=HYPERLINK(\"https://x\",\"y\")");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("TABLE_CELL");
            assertThat(row.get(11)).isEqualTo("-42");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("TABLE_CELL");
            assertThat(row.get(11)).isEqualTo("'\n+CRFormula");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("TABLE_CELL");
            assertThat(row.get(11)).isEqualTo("-12.5");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("TABLE_CELL");
            assertThat(row.get(11)).isEqualTo("'-2+3+cmd|'/C calc'!A0");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(6)).isEqualTo("'@MetricsSec");
            assertThat(row.get(7)).isEqualTo("'-Status");
            assertThat(row.get(9)).isEqualTo("METRIC");
            assertThat(row.get(10)).isEqualTo("'=MetricLabel");
            assertThat(row.get(11)).isEqualTo("'@MetricVal");
            assertThat(row.get(12)).isEqualTo("'+Unit");
        });
        assertThat(csvRows).anySatisfy(row -> {
            assertThat(row.get(9)).isEqualTo("METRIC");
            assertThat(row.get(10)).isEqualTo("Variance");
            assertThat(row.get(11)).isEqualTo("-15.25");
        });

        // Verify JSON preserves original values without CSV quote prefixes
        byte[] jsonBytes = Files.readAllBytes(tempArtifactsDir.resolve(artifacts.get(2).getStorageKey()));
        Map<String, Object> parsedJson = objectMapper.readValue(jsonBytes, new TypeReference<>() {});
        @SuppressWarnings("unchecked")
        Map<String, Object> jsonMetadata = (Map<String, Object>) parsedJson.get("metadata");
        assertThat(jsonMetadata)
                .containsEntry("reportType", "=1+1")
                .containsEntry("title", "+TitleFormula")
                .containsEntry("companyName", "@CompanyFormula")
                .containsEntry("confidentiality", "-ConfFormula")
                .containsEntry("reportStatus", "=StatusFormula");
        assertThat(parsedJson.get("executiveSummary")).isEqualTo("=ExecSummary\nNextLine");

        // Verify PDF parses cleanly and preserves original title without CSV quote prefixes
        byte[] pdfBytes = Files.readAllBytes(tempArtifactsDir.resolve(artifacts.get(3).getStorageKey()));
        try (PDDocument pdfDoc = Loader.loadPDF(pdfBytes)) {
            String pdfText = new PDFTextStripper().getText(pdfDoc);
            assertThat(pdfText).contains("+TitleFormula");
            assertThat(pdfText).doesNotContain("'+TitleFormula");
        }
    }

    @Test
    void normalizesEmbeddedNewlinesAndControlCharsInSingleLineFieldsWhilePreservingMultilineSectionsAndCells()
            throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();

        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("Cost\nCenter", "FIN-100");
        metadata.put("Audit\rRegion", "EMEA");
        metadata.put("Ledger\r\nOwner", "Ops");

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("reportType", "daily-reconciliation");
        payload.put("format", "PDF");
        payload.put("title", "Daily\nSettlement\rAudit\r\nSummary");
        payload.put("companyName", "Run\nWeave\rGlobal\r\nCorp");
        payload.put("confidentiality", "CONFI\nDEN\rTIAL\r\nONLY");
        payload.put("status", "COM\nPLETED\r\nOK");
        payload.put("metadata", metadata);
        payload.put("executiveSummary", "Summary line 1\nSummary line 2\r\nSummary line 3");
        payload.put("sections", List.of(
                Map.of(
                        "name", "Detailed Commentary",
                        "type", "TEXT",
                        "content", "Paragraph 1 line A\nParagraph 1 line B\r\n\r\nParagraph 2"
                ),
                Map.of(
                        "name", "Structured Entries",
                        "type", "TABLE",
                        "columns", List.of("Item", "Notes"),
                        "rows", List.of(
                                List.of("ROW-1", "Cell line 1\nCell line 2\r\nCell line 3")
                        )
                ),
                Map.of(
                        "name", "Metric Control Coverage",
                        "type", "METRICS",
                        "metrics", List.of(
                                Map.of(
                                        "label", "Net\nMargin\r\nPct",
                                        "value", "98.5\u0007\n\r\n",
                                        "unit", "PCT\t\nEUR",
                                        "status", "On\rTrack\nOK\u001B"
                                ),
                                Map.of(
                                        "label", "Latency\u0085Check",
                                        "value", "12\tms\r\n",
                                        "status", "Healthy\t\n✓"
                                )
                        )
                )
        ));

        JobExecutionContext ctx = new JobExecutionContext(jobId, executionId, 1, payload);
        JobExecutionResult result = handler.execute(ctx);

        assertThat(result.success()).isTrue();
        assertThat(result.resultSummary()).containsEntry("title", "Daily Settlement Audit Summary");

        Artifact persisted = verifyAndCaptureSingleArtifact(jobId, executionId);
        byte[] pdfBytes = Files.readAllBytes(tempArtifactsDir.resolve(persisted.getStorageKey()));
        assertThat(new String(pdfBytes, 0, 5, StandardCharsets.US_ASCII)).isEqualTo("%PDF-");

        try (PDDocument pdfDoc = Loader.loadPDF(pdfBytes)) {
            assertThat(pdfDoc.getDocumentInformation().getTitle())
                    .isEqualTo("Daily Settlement Audit Summary");
            assertThat(pdfDoc.getDocumentInformation().getAuthor())
                    .isEqualTo("Run Weave Global Corp");

            String rawText = new PDFTextStripper().getText(pdfDoc);
            String normalizedText = rawText.replaceAll("\\s+", " ");
            assertThat(normalizedText).contains("Daily Settlement Audit Summary");
            assertThat(normalizedText).contains("RUN WEAVE GLOBAL CORP");
            assertThat(normalizedText).contains("CONFI DEN TIAL ONLY");
            assertThat(normalizedText).contains("COST CENTER");
            assertThat(normalizedText).contains("AUDIT REGION");
            assertThat(normalizedText).contains("LEDGER OWNER");
            assertThat(normalizedText).contains("NET MARGIN PCT");
            assertThat(normalizedText).contains("98.5");
            assertThat(normalizedText).contains("On Track OK");
            assertThat(normalizedText).contains("Summary line 1 Summary line 2 Summary line 3");
            assertThat(normalizedText).contains("Paragraph 1 line A Paragraph 1 line B");
            assertThat(normalizedText).contains("Paragraph 2");
            assertThat(normalizedText).contains("Cell line 1 Cell line 2 Cell line 3");
            assertThat(normalizedText).contains("Page 1 of " + pdfDoc.getNumberOfPages());

            // Multiline TEXT section preserves distinct line breaks inside rendered PDF
            assertThat(rawText).contains("Paragraph 1 line A");
            assertThat(rawText).contains("Paragraph 1 line B");
            assertThat(rawText).contains("Cell line 1");
            assertThat(rawText).contains("Cell line 2");
            assertThat(rawText).contains("Cell line 3");
        }
    }

    @Test
    void rendererHandlesRawControlCharsLongSingleLineFieldsAndMultiPageLayoutWithoutOverlap()
            throws Exception {
        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();

        Map<String, String> rawMetadata = new LinkedHashMap<>();
        rawMetadata.put("Extremely\nLong_Metadata_Key_For_Testing_Truncation_Bounds_Across_Two_Columns_Width",
                "EMEA Clearing Desk");
        rawMetadata.put("Control\r\nKey\u0007", "Value\nLine2");

        List<List<String>> rows = new ArrayList<>();
        for (int i = 1; i <= 75; i++) {
            rows.add(List.of(
                    "REC-" + i,
                    "LineA\nLineB entry #" + i + " for multi-page continuation header and footer coverage"
            ));
        }

        ReportDocument rawDoc = new ReportDocument(
                jobId,
                executionId,
                1,
                "daily\nreconciliation\r\naudit",
                "PDF",
                "Reconciliation\nMulti-Page\r\nControl Test",
                "VeryLongEnterpriseCompanyNameThatExceedsStandardHeaderAndFooterSpaceWithoutWrapping_RunWeaveGlobalHoldingsInc",
                "ULTRA_LONG_CONFIDENTIALITY_CLASSIFICATION_BANNER_INTERNAL_AUDIT_RESTRICTED",
                "COM\nPLETED\u0007",
                Instant.now(),
                "Executive Summary\nPreserves Line Breaks",
                true,
                rawMetadata,
                List.of(
                        new ReportDocument.ReportSection(
                                1,
                                "Key\nMetrics",
                                ReportSectionType.METRICS,
                                List.of(),
                                null,
                                List.of(
                                        new ReportDocument.ReportMetric(
                                                "ExtremelyLongMetricLabel\nWithControl\u0007AndSpaces",
                                                "12345678901234567890\r\n98765",
                                                "USD\nMILLIONS",
                                                "VerificationStatusLongText\tOK\r\nPassed"
                                        ),
                                        new ReportDocument.ReportMetric(
                                                "Throughput",
                                                "42000\u0085ops/sec",
                                                null,
                                                "Stable"
                                        ),
                                        new ReportDocument.ReportMetric(
                                                "Error Rate",
                                                "0.00%",
                                                null,
                                                "Green"
                                        )
                                ),
                                true
                        ),
                        new ReportDocument.ReportSection(
                                2,
                                "Ledger\nTable",
                                ReportSectionType.TABLE,
                                List.of(),
                                new ReportDocument.ReportTable(
                                        List.of("Code", "Multiline\nNotes"),
                                        rows
                                ),
                                List.of(),
                                true
                        )
                )
        );

        CorporatePdfReportRenderer renderer = new CorporatePdfReportRenderer();
        byte[] pdfBytes = renderer.render(rawDoc, () -> {});
        assertThat(new String(pdfBytes, 0, 5, StandardCharsets.US_ASCII)).isEqualTo("%PDF-");

        try (PDDocument pdfDoc = Loader.loadPDF(pdfBytes)) {
            int pages = pdfDoc.getNumberOfPages();
            assertThat(pages).isGreaterThanOrEqualTo(3);
            assertThat(pdfDoc.getDocumentInformation().getTitle())
                    .isEqualTo("Reconciliation Multi-Page Control Test");

            List<List<WordSpan>> pageSpans = extractWordSpansPerPage(pdfDoc);
            assertThat(pageSpans).hasSize(pages);

            // Page 1 cover header row (top of page): left brand emblem text and right confidentiality pill do not overlap
            assertHorizontalNonOverlapOnTopRow(pageSpans.get(0));

            // Continuation pages 2..N: left continuation header and right confidentiality label do not overlap
            for (int p = 1; p < pages; p++) {
                assertHorizontalNonOverlapOnTopRow(pageSpans.get(p));
            }

            // Every page footer row: left company/timestamp, center confidentiality, and right Page X of Y never overlap
            for (int p = 0; p < pages; p++) {
                assertFooterNonOverlap(pageSpans.get(p), p + 1, pages);
            }
        }
    }

    private record WordSpan(float minX, float maxX, float y, String text) {}

    private static List<List<WordSpan>> extractWordSpansPerPage(PDDocument doc) throws Exception {
        List<List<WordSpan>> perPage = new ArrayList<>();
        for (int p = 1; p <= doc.getNumberOfPages(); p++) {
            Map<Integer, List<TextPosition>> byLine = new TreeMap<>();
            PDFTextStripper stripper = new PDFTextStripper() {
                @Override
                protected void writeString(String text, List<TextPosition> textPositions) {
                    if (textPositions.isEmpty()) {
                        return;
                    }
                    int roundedY = Math.round(textPositions.getFirst().getYDirAdj());
                    byLine.computeIfAbsent(roundedY, k -> new ArrayList<>()).addAll(textPositions);
                }
            };
            stripper.setSortByPosition(true);
            stripper.setStartPage(p);
            stripper.setEndPage(p);
            stripper.getText(doc);

            List<WordSpan> spans = new ArrayList<>();
            for (Map.Entry<Integer, List<TextPosition>> entry : byLine.entrySet()) {
                List<TextPosition> line = entry.getValue();
                line.sort((a, b) -> Float.compare(a.getXDirAdj(), b.getXDirAdj()));
                // Group contiguous glyphs separated by more than 12pt into distinct visual runs
                float minX = -1f;
                float maxX = -1f;
                StringBuilder sb = new StringBuilder();
                for (TextPosition tp : line) {
                    float startX = tp.getXDirAdj();
                    float endX = startX + tp.getWidthDirAdj();
                    if (sb.isEmpty()) {
                        minX = startX;
                        maxX = endX;
                        sb.append(tp.getUnicode());
                    } else if (startX - maxX > 12f) {
                        spans.add(new WordSpan(minX, maxX, entry.getKey(), sb.toString().trim()));
                        sb.setLength(0);
                        minX = startX;
                        maxX = endX;
                        sb.append(tp.getUnicode());
                    } else {
                        maxX = Math.max(maxX, endX);
                        sb.append(tp.getUnicode());
                    }
                }
                if (!sb.isEmpty()) {
                    spans.add(new WordSpan(minX, maxX, entry.getKey(), sb.toString().trim()));
                }
            }
            perPage.add(spans);
        }
        return perPage;
    }

    private static void assertHorizontalNonOverlapOnTopRow(List<WordSpan> spans) {
        assertThat(spans).isNotEmpty();
        float topY = spans.getFirst().y();
        List<WordSpan> topRow = spans.stream()
                .filter(s -> Math.abs(s.y() - topY) <= 4f && !s.text().isEmpty())
                .sorted(java.util.Comparator.comparingDouble(WordSpan::minX))
                .toList();
        assertThat(topRow.size()).isGreaterThanOrEqualTo(2);
        for (int i = 1; i < topRow.size(); i++) {
            assertThat(topRow.get(i - 1).maxX())
                    .as("Expected no horizontal overlap between '%s' and '%s' on top row",
                            topRow.get(i - 1).text(), topRow.get(i).text())
                    .isLessThan(topRow.get(i).minX());
        }
    }

    private static void assertFooterNonOverlap(List<WordSpan> spans, int pageNum, int totalPages) {
        float maxY = spans.stream().map(WordSpan::y).max(Float::compare).orElse(0f);
        List<WordSpan> footerRow = spans.stream()
                .filter(s -> Math.abs(s.y() - maxY) <= 3f && !s.text().isEmpty())
                .sorted(java.util.Comparator.comparingDouble(WordSpan::minX))
                .toList();
        assertThat(footerRow.size()).isGreaterThanOrEqualTo(3);
        String joined = String.join(" ", footerRow.stream().map(WordSpan::text).toList());
        assertThat(joined).contains("Page " + pageNum + " of " + totalPages);
        for (int i = 1; i < footerRow.size(); i++) {
            assertThat(footerRow.get(i - 1).maxX())
                    .as("Expected no horizontal overlap in footer on page %d between '%s' and '%s'",
                            pageNum, footerRow.get(i - 1).text(), footerRow.get(i).text())
                    .isLessThan(footerRow.get(i).minX());
        }
    }

    private Artifact verifyAndCaptureSingleArtifact(UUID jobId, UUID executionId) {
        var captor = org.mockito.ArgumentCaptor.forClass(Artifact.class);
        verify(artifactRepository).saveAndFlush(captor.capture());
        Artifact artifact = captor.getValue();
        assertThat(artifact.getJobId()).isEqualTo(jobId);
        assertThat(artifact.getExecutionId()).isEqualTo(executionId);
        return artifact;
    }

    private static List<List<String>> parseCsv(String csv) {
        List<List<String>> rows = new ArrayList<>();
        List<String> currentRow = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < csv.length(); i++) {
            char c = csv.charAt(i);
            if (inQuotes) {
                if (c == '"') {
                    if (i + 1 < csv.length() && csv.charAt(i + 1) == '"') {
                        field.append('"');
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    field.append(c);
                }
            } else if (c == '"') {
                inQuotes = true;
            } else if (c == ',') {
                currentRow.add(field.toString());
                field.setLength(0);
            } else if (c == '\n') {
                currentRow.add(field.toString());
                field.setLength(0);
                rows.add(currentRow);
                currentRow = new ArrayList<>();
            } else if (c == '\r') {
                if (i + 1 < csv.length() && csv.charAt(i + 1) == '\n') {
                    i++;
                }
                currentRow.add(field.toString());
                field.setLength(0);
                rows.add(currentRow);
                currentRow = new ArrayList<>();
            } else {
                field.append(c);
            }
        }
        assertThat(inQuotes).isFalse();
        if (!field.isEmpty() || !currentRow.isEmpty()) {
            currentRow.add(field.toString());
            rows.add(currentRow);
        }
        return rows;
    }
}
