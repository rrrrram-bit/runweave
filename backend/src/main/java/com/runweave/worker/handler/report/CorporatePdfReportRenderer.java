package com.runweave.worker.handler.report;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDDocumentInformation;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.font.PDFont;
import org.apache.pdfbox.pdmodel.font.PDType0Font;

import java.awt.Color;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Renders a {@link ReportDocument} into a multi-page, corporate-grade PDF document using Apache PDFBox
 * with embedded Unicode TrueType fonts (DejaVu Sans), structured metadata panels, Executive Summary
 * callout, repeating multi-page table headers, KPI metric cards, and {@code Page X of Y} footers.
 */
public class CorporatePdfReportRenderer {

    @FunctionalInterface
    public interface CancellationChecker {
        void check() throws InterruptedException;
    }

    private static final String FONT_REGULAR = "/fonts/DejaVuSans.ttf";
    private static final String FONT_BOLD = "/fonts/DejaVuSans-Bold.ttf";
    private static final String FONT_OBLIQUE = "/fonts/DejaVuSans-Oblique.ttf";
    private static final String FONT_MONO = "/fonts/DejaVuSansMono.ttf";

    private static final DateTimeFormatter TIMESTAMP_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'").withZone(ZoneOffset.UTC);

    // Page geometry (A4 portrait, points)
    private static final PDRectangle PAGE_SIZE = PDRectangle.A4;
    private static final float PAGE_WIDTH = PAGE_SIZE.getWidth();
    private static final float PAGE_HEIGHT = PAGE_SIZE.getHeight();
    private static final float MARGIN_X = 48f;
    private static final float MARGIN_TOP = 50f;
    private static final float MARGIN_BOTTOM = 54f;
    private static final float CONTENT_WIDTH = PAGE_WIDTH - (2f * MARGIN_X);
    private static final float CONTENT_BOTTOM_Y = MARGIN_BOTTOM + 8f;
    private static final float CONTINUATION_TOP_Y = PAGE_HEIGHT - MARGIN_TOP - 22f;

    // Typography sizes & leading
    private static final float TITLE_SIZE = 19f;
    private static final float TITLE_LEADING = 24f;
    private static final float SECTION_HEADING_SIZE = 12.5f;
    private static final float BODY_SIZE = 9.5f;
    private static final float BODY_LEADING = 14f;
    private static final float TABLE_HEADER_SIZE = 8.5f;
    private static final float TABLE_CELL_SIZE = 8.5f;
    private static final float TABLE_CELL_LEADING = 11.5f;
    private static final float CELL_PAD_X = 6f;
    private static final float CELL_PAD_Y = 5f;
    private static final float SMALL_SIZE = 8f;

    // Enterprise Slate + RunWeave Sky/Navy Palette
    private static final Color BRAND_NAVY = new Color(15, 23, 42);
    private static final Color BRAND_ACCENT = new Color(3, 105, 161);
    private static final Color TEXT_BODY = new Color(30, 41, 59);
    private static final Color TEXT_MUTED = new Color(71, 85, 105);
    private static final Color SURFACE_SOFT = new Color(248, 250, 252);
    private static final Color SURFACE_ALT_ROW = new Color(241, 245, 249);
    private static final Color BORDER_SUBTLE = new Color(203, 213, 225);
    private static final Color CONF_BG = new Color(254, 243, 199);
    private static final Color CONF_TEXT = new Color(146, 64, 14);
    private static final Color CONF_BORDER = new Color(245, 158, 11);
    private static final Color WHITE = Color.WHITE;

    public byte[] render(ReportDocument document, CancellationChecker cancellationChecker)
            throws InterruptedException {
        Objects.requireNonNull(document, "document must not be null");
        CancellationChecker checker = cancellationChecker != null ? cancellationChecker : () -> {};
        checker.check();

        try (PDDocument pdf = new PDDocument();
             ByteArrayOutputStream output = new ByteArrayOutputStream()) {

            configureDocumentInfo(pdf, document);
            FontSet fonts = loadFonts(pdf);
            RenderSession session = new RenderSession(pdf, document, fonts, checker);
            session.renderAll();

            checker.check();
            pdf.save(output);
            return output.toByteArray();
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to render PDF report", ex);
        }
    }

    private static void configureDocumentInfo(PDDocument pdf, ReportDocument document) {
        PDDocumentInformation info = pdf.getDocumentInformation();
        String cleanTitle = normalizeSingleLineRaw(document.title());
        String cleanCompany = normalizeSingleLineRaw(document.companyName());
        String cleanType = normalizeSingleLineRaw(document.reportType());
        info.setTitle(cleanTitle);
        info.setAuthor(cleanCompany);
        info.setSubject(cleanType);
        info.setCreator(cleanCompany + " Orchestration Platform");
        info.setProducer("RunWeave PDF Report Engine");
        Calendar cal = Calendar.getInstance(java.util.TimeZone.getTimeZone(ZoneOffset.UTC));
        cal.setTimeInMillis(document.generatedAt().toEpochMilli());
        info.setCreationDate(cal);
        info.setModificationDate(cal);
    }

    private static String normalizeSingleLineRaw(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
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

    private static FontSet loadFonts(PDDocument pdf) throws IOException {
        return new FontSet(
                loadFont(pdf, FONT_REGULAR),
                loadFont(pdf, FONT_BOLD),
                loadFont(pdf, FONT_OBLIQUE),
                loadFont(pdf, FONT_MONO)
        );
    }

    private static PDFont loadFont(PDDocument pdf, String resourcePath) throws IOException {
        try (InputStream stream = CorporatePdfReportRenderer.class.getResourceAsStream(resourcePath)) {
            if (stream == null) {
                throw new IOException("Bundled font resource not found: " + resourcePath);
            }
            return PDType0Font.load(pdf, stream, true);
        }
    }

    private record FontSet(PDFont regular, PDFont bold, PDFont oblique, PDFont mono) {
    }

    private static final class RenderSession {
        private final PDDocument pdf;
        private final ReportDocument doc;
        private final FontSet fonts;
        private final CancellationChecker checker;
        private final Map<PDFont, Map<Integer, Boolean>> glyphSupportCache = new HashMap<>();

        private PDPageContentStream cs;
        private float cursorY;
        private int pageNumber;

        private RenderSession(PDDocument pdf, ReportDocument doc, FontSet fonts, CancellationChecker checker) {
            this.pdf = pdf;
            this.doc = doc;
            this.fonts = fonts;
            this.checker = checker;
        }

        private void renderAll() throws IOException, InterruptedException {
            startFirstPage();
            drawCoverHeaderAndTitle();
            drawExecutiveInformation();
            drawExecutiveSummary();
            drawSections();
            closeCurrentStream();
            stampFootersOnAllPages();
        }

        private void startFirstPage() throws IOException, InterruptedException {
            checker.check();
            PDPage page = new PDPage(PAGE_SIZE);
            pdf.addPage(page);
            pageNumber = 1;
            cs = new PDPageContentStream(pdf, page);
            cursorY = PAGE_HEIGHT - MARGIN_TOP;
        }

        private void startNewPage() throws IOException, InterruptedException {
            checker.check();
            closeCurrentStream();
            PDPage page = new PDPage(PAGE_SIZE);
            pdf.addPage(page);
            pageNumber++;
            cs = new PDPageContentStream(pdf, page);
            drawContinuationHeader();
            cursorY = CONTINUATION_TOP_Y;
        }

        private void closeCurrentStream() throws IOException {
            if (cs != null) {
                cs.close();
                cs = null;
            }
        }

        private void ensureSpace(float requiredHeight) throws IOException, InterruptedException {
            if (cursorY - requiredHeight < CONTENT_BOTTOM_Y) {
                startNewPage();
            }
        }

        private void drawContinuationHeader() throws IOException {
            float headerY = PAGE_HEIGHT - MARGIN_TOP + 6f;
            String rightLabel = sanitizeSingleLine(
                    fonts.bold(), normalizeSingleLineRaw(doc.confidentiality()).toUpperCase(Locale.ROOT));
            rightLabel = truncateToWidth(fonts.bold(), SMALL_SIZE, rightLabel, 140f);
            float rightWidth = textWidth(fonts.bold(), SMALL_SIZE, rightLabel);

            float leftMaxWidth = Math.max(80f, CONTENT_WIDTH - rightWidth - 16f);
            String leftLabel = sanitizeSingleLine(
                    fonts.bold(),
                    normalizeSingleLineRaw(doc.companyName()) + "  |  " + normalizeSingleLineRaw(doc.title()));
            leftLabel = truncateToWidth(fonts.bold(), SMALL_SIZE, leftLabel, leftMaxWidth);
            drawText(fonts.bold(), SMALL_SIZE, BRAND_NAVY, MARGIN_X, headerY, leftLabel);

            drawText(fonts.bold(), SMALL_SIZE, TEXT_MUTED, PAGE_WIDTH - MARGIN_X - rightWidth, headerY, rightLabel);

            drawLine(MARGIN_X, headerY - 6f, PAGE_WIDTH - MARGIN_X, headerY - 6f, BORDER_SUBTLE, 0.75f);
        }

        private void drawCoverHeaderAndTitle() throws IOException, InterruptedException {
            checker.check();

            // Vector brand emblem (RunWeave stacked orchestration layers mark)
            float markX = MARGIN_X;
            float markTopY = cursorY;
            drawRect(markX, markTopY - 16f, 16f, 16f, BRAND_NAVY, null, 0f);
            drawRect(markX + 3f, markTopY - 6.5f, 10f, 3f, WHITE, null, 0f);
            drawRect(markX + 3f, markTopY - 11.5f, 10f, 3f, new Color(56, 189, 248), null, 0f);

            // Confidentiality pill + Report ID on right (measured first so company wordmark never overlaps)
            String confText = sanitizeSingleLine(
                    fonts.bold(), normalizeSingleLineRaw(doc.confidentiality()).toUpperCase(Locale.ROOT));
            confText = truncateToWidth(fonts.bold(), 7.5f, confText, 136f);
            float confTextWidth = textWidth(fonts.bold(), 7.5f, confText);
            float pillWidth = confTextWidth + 14f;
            float pillHeight = 15f;
            float pillX = PAGE_WIDTH - MARGIN_X - pillWidth;
            float pillY = markTopY - 13f;

            boolean isPublic = "PUBLIC".equalsIgnoreCase(doc.confidentiality())
                    || "INTERNAL".equalsIgnoreCase(doc.confidentiality());
            Color pillBg = isPublic ? SURFACE_ALT_ROW : CONF_BG;
            Color pillFg = isPublic ? TEXT_MUTED : CONF_TEXT;
            Color pillBorder = isPublic ? BORDER_SUBTLE : CONF_BORDER;
            drawRect(pillX, pillY, pillWidth, pillHeight, pillBg, pillBorder, 0.75f);
            drawText(fonts.bold(), 7.5f, pillFg, pillX + 7f, pillY + 4.5f, confText);

            String reportId = "RPT-" + doc.executionId().toString().substring(0, 8).toUpperCase(Locale.ROOT);
            String idLabel = sanitizeSingleLine(fonts.mono(), "Report ID: " + reportId);
            float idWidth = textWidth(fonts.mono(), 7.5f, idLabel);
            drawText(fonts.mono(), 7.5f, TEXT_MUTED, PAGE_WIDTH - MARGIN_X - idWidth, pillY - 11f, idLabel);

            // Company wordmark bounded strictly left of the right metadata block
            float rightObstacleX = Math.min(pillX, PAGE_WIDTH - MARGIN_X - idWidth);
            float maxBrandWidth = Math.max(80f, rightObstacleX - (markX + 24f) - 12f);
            String brandName = truncateToWidth(
                    fonts.bold(), 12f,
                    sanitizeSingleLine(fonts.bold(), normalizeSingleLineRaw(doc.companyName()).toUpperCase(Locale.ROOT)),
                    maxBrandWidth);
            drawText(fonts.bold(), 12f, BRAND_NAVY, markX + 24f, markTopY - 10f, brandName);
            String subBrand = truncateToWidth(
                    fonts.regular(), 7.5f,
                    sanitizeSingleLine(fonts.regular(), "DISTRIBUTED ORCHESTRATION REPORT"),
                    maxBrandWidth);
            drawText(fonts.regular(), 7.5f, BRAND_ACCENT, markX + 24f, markTopY - 19f, subBrand);

            cursorY = markTopY - 30f;
            drawLine(MARGIN_X, cursorY, PAGE_WIDTH - MARGIN_X, cursorY, BRAND_ACCENT, 1.5f);
            cursorY -= 22f;

            // Prominent Report Title
            List<String> titleLines = wrapText(fonts.bold(), TITLE_SIZE, normalizeSingleLineRaw(doc.title()), CONTENT_WIDTH);
            for (String line : titleLines) {
                ensureSpace(TITLE_LEADING);
                drawText(fonts.bold(), TITLE_SIZE, BRAND_NAVY, MARGIN_X, cursorY, line);
                cursorY -= TITLE_LEADING;
            }

            // Subtitle line with reportType and generated timestamp
            String timestampStr = TIMESTAMP_FORMATTER.format(doc.generatedAt());
            String subtitle = "Report Type: " + normalizeSingleLineRaw(doc.reportType()) + "    |    Generated: " + timestampStr;
            List<String> subLines = wrapText(fonts.regular(), 9.5f, subtitle, CONTENT_WIDTH);
            for (String line : subLines) {
                ensureSpace(14f);
                drawText(fonts.regular(), 9.5f, TEXT_MUTED, MARGIN_X, cursorY + 4f, line);
                cursorY -= 14f;
            }

            cursorY -= 10f;
        }

        private void drawExecutiveInformation() throws IOException, InterruptedException {
            checker.check();

            List<Map.Entry<String, String>> infoItems = new ArrayList<>();
            infoItems.add(Map.entry("Report Name", normalizeSingleLineRaw(doc.title())));
            infoItems.add(Map.entry("Report Type", normalizeSingleLineRaw(doc.reportType())));
            infoItems.add(Map.entry("Generated Date", TIMESTAMP_FORMATTER.format(doc.generatedAt())));
            infoItems.add(Map.entry("Report Status", normalizeSingleLineRaw(doc.reportStatus())));
            for (Map.Entry<String, String> entry : doc.metadata().entrySet()) {
                infoItems.add(Map.entry(normalizeSingleLineRaw(entry.getKey()), entry.getValue()));
            }

            int rowCount = (int) Math.ceil(infoItems.size() / 2.0);
            float colWidth = CONTENT_WIDTH / 2f;
            float cellPad = 8f;

            // Pre-compute heights per 2-column row
            List<Float> rowHeights = new ArrayList<>(rowCount);
            List<List<String>> wrappedValues = new ArrayList<>(infoItems.size());
            for (Map.Entry<String, String> item : infoItems) {
                List<String> lines = wrapText(fonts.bold(), 9f, item.getValue(), colWidth - (2 * cellPad));
                wrappedValues.add(lines);
            }
            float totalCardHeight = 0f;
            for (int r = 0; r < rowCount; r++) {
                int leftIdx = r * 2;
                int rightIdx = leftIdx + 1;
                int maxLines = wrappedValues.get(leftIdx).size();
                if (rightIdx < wrappedValues.size()) {
                    maxLines = Math.max(maxLines, wrappedValues.get(rightIdx).size());
                }
                float h = 16f + (maxLines * 12f) + 6f;
                rowHeights.add(h);
                totalCardHeight += h;
            }

            float techStripHeight = 20f;
            ensureSpace(totalCardHeight + techStripHeight + 18f);

            // Header bar for Executive Information
            float panelTopY = cursorY;
            drawRect(MARGIN_X, panelTopY - totalCardHeight, CONTENT_WIDTH, totalCardHeight,
                    SURFACE_SOFT, BORDER_SUBTLE, 0.75f);

            float rowTop = panelTopY;
            for (int r = 0; r < rowCount; r++) {
                float rowH = rowHeights.get(r);
                if (r > 0) {
                    drawLine(MARGIN_X, rowTop, PAGE_WIDTH - MARGIN_X, rowTop, BORDER_SUBTLE, 0.5f);
                }
                drawLine(MARGIN_X + colWidth, rowTop, MARGIN_X + colWidth, rowTop - rowH, BORDER_SUBTLE, 0.5f);

                for (int c = 0; c < 2; c++) {
                    int idx = r * 2 + c;
                    if (idx >= infoItems.size()) {
                        continue;
                    }
                    float x = MARGIN_X + (c * colWidth) + cellPad;
                    String label = truncateToWidth(
                            fonts.bold(),
                            7.2f,
                            sanitizeSingleLine(fonts.bold(), infoItems.get(idx).getKey().toUpperCase(Locale.ROOT)),
                            colWidth - (2 * cellPad));
                    drawText(fonts.bold(), 7.2f, TEXT_MUTED, x, rowTop - 11f, label);

                    float valY = rowTop - 23f;
                    for (String line : wrappedValues.get(idx)) {
                        drawText(fonts.bold(), 9f, BRAND_NAVY, x, valY, line);
                        valY -= 12f;
                    }
                }
                rowTop -= rowH;
            }

            cursorY = panelTopY - totalCardHeight;

            // Subdued Technical Identifiers Strip below the executive card
            drawRect(MARGIN_X, cursorY - techStripHeight, CONTENT_WIDTH, techStripHeight,
                    SURFACE_ALT_ROW, BORDER_SUBTLE, 0.75f);
            String techText = sanitizeSingleLine(fonts.mono(),
                    "Job ID: " + doc.jobId() + "   ·   Execution ID: " + doc.executionId()
                            + "   ·   Attempt #" + doc.attemptNumber());
            techText = truncateToWidth(fonts.mono(), 7.2f, techText, CONTENT_WIDTH - 16f);
            drawText(fonts.mono(), 7.2f, TEXT_MUTED, MARGIN_X + 8f, cursorY - 13f, techText);

            cursorY -= (techStripHeight + 16f);
        }

        private void drawExecutiveSummary() throws IOException, InterruptedException {
            checker.check();

            float innerPadX = 12f;
            float innerPadTop = 12f;
            float innerPadBottom = 10f;
            float maxTextWidth = CONTENT_WIDTH - (2f * innerPadX);

            List<String> summaryParagraphs = List.of(doc.executiveSummary().split("\\n{2,}"));
            List<List<String>> wrappedParagraphs = new ArrayList<>(summaryParagraphs.size());
            int totalLines = 0;
            for (String p : summaryParagraphs) {
                List<String> lines = wrapText(
                        doc.executiveSummaryProvided() ? fonts.regular() : fonts.oblique(),
                        BODY_SIZE,
                        p.trim(),
                        maxTextWidth
                );
                wrappedParagraphs.add(lines);
                totalLines += lines.size();
            }

            float headingBlockH = 18f;
            float bodyBlockH = (totalLines * BODY_LEADING) + Math.max(0, wrappedParagraphs.size() - 1) * 5f;
            float boxHeight = innerPadTop + headingBlockH + bodyBlockH + innerPadBottom;

            if (boxHeight <= (PAGE_HEIGHT - MARGIN_TOP - MARGIN_BOTTOM - 30f)) {
                ensureSpace(boxHeight + 14f);
                float boxTop = cursorY;
                drawRect(MARGIN_X, boxTop - boxHeight, CONTENT_WIDTH, boxHeight,
                        SURFACE_SOFT, BORDER_SUBTLE, 0.75f);
                drawRect(MARGIN_X, boxTop - boxHeight, 3.5f, boxHeight, BRAND_ACCENT, null, 0f);

                drawText(fonts.bold(), 11f, BRAND_NAVY, MARGIN_X + innerPadX, boxTop - innerPadTop - 9f,
                        "Executive Summary");

                float y = boxTop - innerPadTop - headingBlockH - 9f;
                PDFont textFont = doc.executiveSummaryProvided() ? fonts.regular() : fonts.oblique();
                Color textColor = doc.executiveSummaryProvided() ? TEXT_BODY : TEXT_MUTED;
                for (int i = 0; i < wrappedParagraphs.size(); i++) {
                    for (String line : wrappedParagraphs.get(i)) {
                        drawText(textFont, BODY_SIZE, textColor, MARGIN_X + innerPadX, y, line);
                        y -= BODY_LEADING;
                    }
                    if (i < wrappedParagraphs.size() - 1) {
                        y -= 5f;
                    }
                }
                cursorY = boxTop - boxHeight - 18f;
            } else {
                // Multi-page executive summary fallback when summary is exceptionally long
                drawSectionHeading("Executive Summary");
                for (String p : summaryParagraphs) {
                    drawParagraph(p.trim(), doc.executiveSummaryProvided() ? fonts.regular() : fonts.oblique(),
                            doc.executiveSummaryProvided() ? TEXT_BODY : TEXT_MUTED);
                }
                cursorY -= 8f;
            }
        }

        private void drawSections() throws IOException, InterruptedException {
            int displayNumber = 1;
            boolean skippedDedicatedExecSummary = false;

            for (ReportDocument.ReportSection section : doc.sections()) {
                checker.check();

                // Avoid duplicating the Executive Summary section when it was promoted to the
                // separated Executive Summary block above.
                if (!skippedDedicatedExecSummary
                        && doc.executiveSummaryProvided()
                        && section.type() == ReportSectionType.TEXT
                        && "executive summary".equalsIgnoreCase(section.name().trim())) {
                    skippedDedicatedExecSummary = true;
                    continue;
                }

                String numberedTitle = (displayNumber++) + ". " + normalizeSingleLineRaw(section.name());
                switch (section.type()) {
                    case TEXT -> drawTextSection(numberedTitle, section);
                    case TABLE -> drawTableSection(numberedTitle, section);
                    case METRICS -> drawMetricsSection(numberedTitle, section);
                }
            }
        }

        private void drawTextSection(String heading, ReportDocument.ReportSection section)
                throws IOException, InterruptedException {
            drawSectionHeading(heading);
            PDFont font = section.contentProvided() ? fonts.regular() : fonts.oblique();
            Color color = section.contentProvided() ? TEXT_BODY : TEXT_MUTED;
            for (String paragraph : section.paragraphs()) {
                checker.check();
                drawParagraph(paragraph, font, color);
            }
            cursorY -= 8f;
        }

        private void drawMetricsSection(String heading, ReportDocument.ReportSection section)
                throws IOException, InterruptedException {
            drawSectionHeading(heading);
            for (String intro : section.paragraphs()) {
                checker.check();
                drawParagraph(intro, fonts.regular(), TEXT_BODY);
            }

            List<ReportDocument.ReportMetric> metrics = section.metrics();
            int cols = Math.min(3, Math.max(1, metrics.size()));
            float gap = 10f;
            float cardWidth = (CONTENT_WIDTH - gap * (cols - 1)) / cols;
            float cardHeight = 52f;

            for (int i = 0; i < metrics.size(); i += cols) {
                checker.check();
                ensureSpace(cardHeight + 8f);
                float rowTop = cursorY;
                for (int c = 0; c < cols && (i + c) < metrics.size(); c++) {
                    ReportDocument.ReportMetric metric = metrics.get(i + c);
                    float cardX = MARGIN_X + c * (cardWidth + gap);
                    drawRect(cardX, rowTop - cardHeight, cardWidth, cardHeight,
                            SURFACE_SOFT, BORDER_SUBTLE, 0.75f);
                    drawRect(cardX, rowTop - 2.5f, cardWidth, 2.5f, BRAND_ACCENT, null, 0f);

                    String label = truncateToWidth(fonts.bold(), 7.5f,
                            sanitizeSingleLine(fonts.bold(), metric.label().toUpperCase(Locale.ROOT)), cardWidth - 16f);
                    drawText(fonts.bold(), 7.5f, TEXT_MUTED, cardX + 8f, rowTop - 15f, label);

                    String valStr = metric.unit() != null
                            ? normalizeSingleLineRaw(metric.value()) + " " + normalizeSingleLineRaw(metric.unit())
                            : normalizeSingleLineRaw(metric.value());
                    valStr = truncateToWidth(fonts.bold(), 13f, sanitizeSingleLine(fonts.bold(), valStr), cardWidth - 16f);
                    drawText(fonts.bold(), 13f, BRAND_NAVY, cardX + 8f, rowTop - 33f, valStr);

                    if (metric.status() != null) {
                        String st = truncateToWidth(fonts.regular(), 7.5f,
                                sanitizeSingleLine(fonts.regular(), metric.status()), cardWidth - 16f);
                        drawText(fonts.regular(), 7.5f, BRAND_ACCENT, cardX + 8f, rowTop - 45f, st);
                    }
                }
                cursorY -= (cardHeight + 10f);
            }
            cursorY -= 6f;
        }

        private void drawTableSection(String heading, ReportDocument.ReportSection section)
                throws IOException, InterruptedException {
            // Ensure heading + header + at least one row stay together on page start
            drawSectionHeadingWithMinBody(heading, 68f);
            for (String intro : section.paragraphs()) {
                checker.check();
                drawParagraph(intro, fonts.regular(), TEXT_BODY);
            }

            ReportDocument.ReportTable table = section.table();
            if (table == null) {
                return;
            }
            List<String> columns = table.columns();
            List<List<String>> rows = table.rows();
            float[] colWidths = computeColumnWidths(columns, rows);

            List<List<String>> wrappedHeaders = new ArrayList<>(columns.size());
            int maxAllowedHeaderLines = Math.max(2,
                    (int) Math.floor(((CONTINUATION_TOP_Y - CONTENT_BOTTOM_Y) * 0.40f - (2f * CELL_PAD_Y))
                            / TABLE_CELL_LEADING));
            int maxHeaderLines = 1;
            for (int c = 0; c < columns.size(); c++) {
                List<String> lines = wrapText(fonts.bold(), TABLE_HEADER_SIZE, columns.get(c),
                        colWidths[c] - (2f * CELL_PAD_X));
                if (lines.size() > maxAllowedHeaderLines) {
                    lines = new ArrayList<>(lines.subList(0, maxAllowedHeaderLines));
                }
                wrappedHeaders.add(lines);
                maxHeaderLines = Math.max(maxHeaderLines, lines.size());
            }
            float headerHeight = (maxHeaderLines * TABLE_CELL_LEADING) + (2f * CELL_PAD_Y);

            ensureSpace(headerHeight + (rows.isEmpty() ? 24f : 26f));
            drawTableHeaderRow(colWidths, wrappedHeaders, headerHeight);

            if (rows.isEmpty()) {
                float emptyRowH = 24f;
                ensureSpace(emptyRowH);
                drawRect(MARGIN_X, cursorY - emptyRowH, CONTENT_WIDTH, emptyRowH, WHITE, BORDER_SUBTLE, 0.6f);
                drawText(fonts.oblique(), TABLE_CELL_SIZE, TEXT_MUTED, MARGIN_X + CELL_PAD_X,
                        cursorY - CELL_PAD_Y - 9f, "No rows supplied for this table.");
                cursorY -= (emptyRowH + 14f);
                return;
            }

            for (int r = 0; r < rows.size(); r++) {
                checker.check();
                List<String> row = rows.get(r);
                List<List<String>> wrappedCells = new ArrayList<>(columns.size());
                int maxLines = 1;
                for (int c = 0; c < columns.size(); c++) {
                    String rawVal = row.get(c);
                    String displayVal = rawVal.isEmpty() ? "—" : rawVal;
                    List<String> cellLines = wrapText(fonts.regular(), TABLE_CELL_SIZE, displayVal,
                            colWidths[c] - (2f * CELL_PAD_X));
                    wrappedCells.add(cellLines);
                    maxLines = Math.max(maxLines, cellLines.size());
                }

                float rowHeight = (maxLines * TABLE_CELL_LEADING) + (2f * CELL_PAD_Y);
                float maxSinglePageRowHeight = Math.max(
                        TABLE_CELL_LEADING + (2f * CELL_PAD_Y),
                        CONTINUATION_TOP_Y - CONTENT_BOTTOM_Y - headerHeight - 4f
                );
                Color bg = (r % 2 == 0) ? WHITE : SURFACE_SOFT;

                if (rowHeight <= maxSinglePageRowHeight) {
                    if (cursorY - rowHeight < CONTENT_BOTTOM_Y) {
                        startNewPage();
                        drawTableHeaderRow(colWidths, wrappedHeaders, headerHeight);
                    }
                    drawTableDataRow(colWidths, wrappedCells, rowHeight, bg);
                } else {
                    // Split exceptionally tall rows cleanly across pages while repeating table header
                    int startLine = 0;
                    while (startLine < maxLines) {
                        checker.check();
                        float avail = cursorY - CONTENT_BOTTOM_Y;
                        int linesThatFit = (int) Math.floor((avail - (2f * CELL_PAD_Y)) / TABLE_CELL_LEADING);
                        if (linesThatFit < 2) {
                            startNewPage();
                            drawTableHeaderRow(colWidths, wrappedHeaders, headerHeight);
                            avail = cursorY - CONTENT_BOTTOM_Y;
                            linesThatFit = Math.max(1, (int) Math.floor((avail - (2f * CELL_PAD_Y)) / TABLE_CELL_LEADING));
                        }
                        int endLine = Math.min(maxLines, startLine + linesThatFit);
                        List<List<String>> slice = new ArrayList<>(columns.size());
                        for (List<String> cellLines : wrappedCells) {
                            if (startLine >= cellLines.size()) {
                                slice.add(List.of());
                            } else {
                                slice.add(cellLines.subList(startLine, Math.min(endLine, cellLines.size())));
                            }
                        }
                        float sliceH = ((endLine - startLine) * TABLE_CELL_LEADING) + (2f * CELL_PAD_Y);
                        drawTableDataRow(colWidths, slice, sliceH, bg);
                        startLine = endLine;
                    }
                }
            }

            cursorY -= 14f;
        }

        private void drawTableHeaderRow(
                float[] colWidths,
                List<List<String>> wrappedHeaders,
                float headerHeight
        ) throws IOException {
            float topY = cursorY;
            drawRect(MARGIN_X, topY - headerHeight, CONTENT_WIDTH, headerHeight, BRAND_NAVY, BRAND_NAVY, 0.75f);

            float x = MARGIN_X;
            for (int c = 0; c < colWidths.length; c++) {
                if (c > 0) {
                    drawLine(x, topY, x, topY - headerHeight, new Color(51, 65, 85), 0.5f);
                }
                float textY = topY - CELL_PAD_Y - 8.5f;
                for (String line : wrappedHeaders.get(c)) {
                    drawText(fonts.bold(), TABLE_HEADER_SIZE, WHITE, x + CELL_PAD_X, textY, line);
                    textY -= TABLE_CELL_LEADING;
                }
                x += colWidths[c];
            }
            cursorY -= headerHeight;
        }

        private void drawTableDataRow(
                float[] colWidths,
                List<List<String>> wrappedCells,
                float rowHeight,
                Color bgColor
        ) throws IOException {
            float topY = cursorY;
            drawRect(MARGIN_X, topY - rowHeight, CONTENT_WIDTH, rowHeight, bgColor, BORDER_SUBTLE, 0.6f);

            float x = MARGIN_X;
            for (int c = 0; c < colWidths.length; c++) {
                if (c > 0) {
                    drawLine(x, topY, x, topY - rowHeight, BORDER_SUBTLE, 0.5f);
                }
                float textY = topY - CELL_PAD_Y - 8.5f;
                for (String line : wrappedCells.get(c)) {
                    drawText(fonts.regular(), TABLE_CELL_SIZE, TEXT_BODY, x + CELL_PAD_X, textY, line);
                    textY -= TABLE_CELL_LEADING;
                }
                x += colWidths[c];
            }
            cursorY -= rowHeight;
        }

        private float[] computeColumnWidths(List<String> columns, List<List<String>> rows) throws IOException {
            int colCount = columns.size();
            float[] weights = new float[colCount];
            for (int c = 0; c < colCount; c++) {
                float w = textWidth(fonts.bold(), TABLE_HEADER_SIZE, sanitizeSingleLine(fonts.bold(), columns.get(c))) + 14f;
                weights[c] = Math.max(w, 44f);
            }
            int sampleRows = Math.min(rows.size(), 40);
            for (int r = 0; r < sampleRows; r++) {
                List<String> row = rows.get(r);
                for (int c = 0; c < colCount; c++) {
                    String cell = row.get(c);
                    String capped = cell.length() > 60 ? cell.substring(0, 60) : cell;
                    float cw = textWidth(fonts.regular(), TABLE_CELL_SIZE, sanitize(fonts.regular(), capped)) + 14f;
                    weights[c] = Math.max(weights[c], Math.min(cw, 240f));
                }
            }

            float minColWidth = Math.min(62f, CONTENT_WIDTH / (colCount * 1.4f));
            float[] widths = new float[colCount];
            float totalWeight = 0f;
            for (float weight : weights) {
                totalWeight += weight;
            }
            for (int c = 0; c < colCount; c++) {
                widths[c] = Math.max(minColWidth, (weights[c] / totalWeight) * CONTENT_WIDTH);
            }
            float sum = 0f;
            for (float w : widths) {
                sum += w;
            }
            float scale = CONTENT_WIDTH / sum;
            for (int c = 0; c < colCount; c++) {
                widths[c] *= scale;
            }
            return widths;
        }

        private void drawSectionHeading(String heading) throws IOException, InterruptedException {
            drawSectionHeadingWithMinBody(heading, 34f);
        }

        private void drawSectionHeadingWithMinBody(String heading, float minFollowingBodyHeight)
                throws IOException, InterruptedException {
            List<String> lines = wrapText(fonts.bold(), SECTION_HEADING_SIZE, heading, CONTENT_WIDTH);
            float headingH = (lines.size() * 17f) + 10f;
            ensureSpace(headingH + minFollowingBodyHeight);

            for (String line : lines) {
                drawText(fonts.bold(), SECTION_HEADING_SIZE, BRAND_NAVY, MARGIN_X, cursorY, line);
                cursorY -= 17f;
            }
            drawLine(MARGIN_X, cursorY + 4f, PAGE_WIDTH - MARGIN_X, cursorY + 4f, BORDER_SUBTLE, 0.75f);
            cursorY -= 10f;
        }

        private void drawParagraph(String paragraph, PDFont font, Color color)
                throws IOException, InterruptedException {
            List<String> lines = wrapText(font, BODY_SIZE, paragraph, CONTENT_WIDTH);
            for (String line : lines) {
                checker.check();
                ensureSpace(BODY_LEADING);
                drawText(font, BODY_SIZE, color, MARGIN_X, cursorY, line);
                cursorY -= BODY_LEADING;
            }
            cursorY -= 5f;
        }

        private void stampFootersOnAllPages() throws IOException, InterruptedException {
            int totalPages = pdf.getNumberOfPages();
            String timestampStr = TIMESTAMP_FORMATTER.format(doc.generatedAt());
            String rawLeftText = sanitizeSingleLine(
                    fonts.regular(), normalizeSingleLineRaw(doc.companyName()) + "  ·  " + timestampStr);
            String rawCenterText = sanitizeSingleLine(
                    fonts.bold(), normalizeSingleLineRaw(doc.confidentiality()).toUpperCase(Locale.ROOT));

            for (int i = 0; i < totalPages; i++) {
                checker.check();
                PDPage page = pdf.getPage(i);
                try (PDPageContentStream footerStream = new PDPageContentStream(
                        pdf, page, PDPageContentStream.AppendMode.APPEND, true, true)) {
                    float ruleY = MARGIN_BOTTOM - 12f;
                    float textY = MARGIN_BOTTOM - 25f;

                    footerStream.setStrokingColor(BORDER_SUBTLE);
                    footerStream.setLineWidth(0.75f);
                    footerStream.moveTo(MARGIN_X, ruleY);
                    footerStream.lineTo(PAGE_WIDTH - MARGIN_X, ruleY);
                    footerStream.stroke();

                    String pageLabel = sanitizeSingleLine(fonts.bold(), "Page " + (i + 1) + " of " + totalPages);
                    float pageWidth = textWidth(fonts.bold(), SMALL_SIZE, pageLabel);

                    float maxCenterWidth = Math.max(40f, Math.min(130f, CONTENT_WIDTH - pageWidth - 140f));
                    String centerText = truncateToWidth(fonts.bold(), SMALL_SIZE, rawCenterText, maxCenterWidth);
                    float centerWidth = textWidth(fonts.bold(), SMALL_SIZE, centerText);
                    float centerX = Math.max(
                            MARGIN_X + 100f,
                            Math.min((PAGE_WIDTH - centerWidth) / 2f, PAGE_WIDTH - MARGIN_X - pageWidth - 12f - centerWidth));

                    float maxLeftWidth = Math.max(40f, centerX - MARGIN_X - 12f);
                    String leftText = truncateToWidth(fonts.regular(), SMALL_SIZE, rawLeftText, maxLeftWidth);

                    footerStream.beginText();
                    footerStream.setFont(fonts.regular(), SMALL_SIZE);
                    footerStream.setNonStrokingColor(TEXT_MUTED);
                    footerStream.newLineAtOffset(MARGIN_X, textY);
                    footerStream.showText(leftText);
                    footerStream.endText();

                    footerStream.beginText();
                    footerStream.setFont(fonts.bold(), SMALL_SIZE);
                    footerStream.setNonStrokingColor(TEXT_MUTED);
                    footerStream.newLineAtOffset(centerX, textY);
                    footerStream.showText(centerText);
                    footerStream.endText();

                    footerStream.beginText();
                    footerStream.setFont(fonts.bold(), SMALL_SIZE);
                    footerStream.setNonStrokingColor(BRAND_NAVY);
                    footerStream.newLineAtOffset(PAGE_WIDTH - MARGIN_X - pageWidth, textY);
                    footerStream.showText(pageLabel);
                    footerStream.endText();
                }
            }
        }

        private void drawText(PDFont font, float size, Color color, float x, float y, String text)
                throws IOException {
            String safeLine = guardLineControlChars(font, text);
            cs.beginText();
            cs.setFont(font, size);
            cs.setNonStrokingColor(color);
            cs.newLineAtOffset(x, y);
            cs.showText(safeLine);
            cs.endText();
        }

        private void drawLine(float x1, float y1, float x2, float y2, Color color, float width)
                throws IOException {
            cs.setStrokingColor(color);
            cs.setLineWidth(width);
            cs.moveTo(x1, y1);
            cs.lineTo(x2, y2);
            cs.stroke();
        }

        private void drawRect(
                float x,
                float y,
                float width,
                float height,
                Color fillColor,
                Color strokeColor,
                float strokeWidth
        ) throws IOException {
            cs.addRect(x, y, width, height);
            if (fillColor != null && strokeColor != null) {
                cs.setNonStrokingColor(fillColor);
                cs.setStrokingColor(strokeColor);
                cs.setLineWidth(strokeWidth);
                cs.fillAndStroke();
            } else if (fillColor != null) {
                cs.setNonStrokingColor(fillColor);
                cs.fill();
            } else if (strokeColor != null) {
                cs.setStrokingColor(strokeColor);
                cs.setLineWidth(strokeWidth);
                cs.stroke();
            }
        }

        private float textWidth(PDFont font, float size, String text) throws IOException {
            String safeLine = guardLineControlChars(font, text);
            if (safeLine.isEmpty()) {
                return 0f;
            }
            return font.getStringWidth(safeLine) / 1000f * size;
        }

        private String truncateToWidth(PDFont font, float size, String text, float maxWidth) throws IOException {
            String safe = sanitizeSingleLine(font, text);
            if (rawTextWidth(font, size, safe) <= maxWidth) {
                return safe;
            }
            String ellipsis = "...";
            if (rawTextWidth(font, size, ellipsis) > maxWidth) {
                return "";
            }
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < safe.length(); ) {
                int cp = safe.codePointAt(i);
                int charCount = Character.charCount(cp);
                String next = sb + safe.substring(i, i + charCount);
                if (rawTextWidth(font, size, next + ellipsis) > maxWidth) {
                    break;
                }
                sb.append(safe, i, i + charCount);
                i += charCount;
            }
            return sb + ellipsis;
        }

        private float rawTextWidth(PDFont font, float size, String safeLine) throws IOException {
            if (safeLine == null || safeLine.isEmpty()) {
                return 0f;
            }
            return font.getStringWidth(safeLine) / 1000f * size;
        }

        private List<String> wrapText(PDFont font, float size, String rawText, float maxWidth) throws IOException {
            String safe = sanitize(font, rawText);
            String[] hardLines = safe.split("\\n", -1);
            List<String> result = new ArrayList<>();

            for (String hardLine : hardLines) {
                if (hardLine.isEmpty()) {
                    result.add("");
                    continue;
                }
                String[] words = hardLine.split(" ", -1);
                StringBuilder current = new StringBuilder();
                for (String word : words) {
                    String candidate = current.isEmpty() ? word : current + " " + word;
                    if (textWidth(font, size, candidate) <= maxWidth) {
                        current.setLength(0);
                        current.append(candidate);
                    } else {
                        if (!current.isEmpty()) {
                            result.add(current.toString());
                            current.setLength(0);
                        }
                        // If a single token exceeds maxWidth, wrap by codepoint
                        if (textWidth(font, size, word) <= maxWidth) {
                            current.append(word);
                        } else {
                            StringBuilder chunk = new StringBuilder();
                            float chunkWidth = 0f;
                            for (int idx = 0; idx < word.length(); ) {
                                int cp = word.codePointAt(idx);
                                int cc = Character.charCount(cp);
                                String piece = word.substring(idx, idx + cc);
                                float pieceWidth = textWidth(font, size, piece);
                                if (!chunk.isEmpty() && chunkWidth + pieceWidth > maxWidth) {
                                    result.add(chunk.toString());
                                    chunk.setLength(0);
                                    chunkWidth = 0f;
                                }
                                chunk.append(piece);
                                chunkWidth += pieceWidth;
                                idx += cc;
                            }
                            if (!chunk.isEmpty()) {
                                current.append(chunk);
                            }
                        }
                    }
                }
                if (!current.isEmpty()) {
                    result.add(current.toString());
                }
            }

            return result.isEmpty() ? List.of("") : result;
        }

        private String sanitizeSingleLine(PDFont font, String raw) {
            if (raw == null || raw.isEmpty()) {
                return "";
            }
            Map<Integer, Boolean> cache = glyphSupportCache.computeIfAbsent(font, ignored -> new HashMap<>());
            StringBuilder out = new StringBuilder(raw.length());
            boolean pendingSpace = false;
            for (int i = 0; i < raw.length(); ) {
                int cp = raw.codePointAt(i);
                i += Character.charCount(cp);
                if (cp == '\r' || cp == '\n' || cp == '\t'
                        || cp == '\u2028' || cp == '\u2029'
                        || Character.isISOControl(cp)
                        || Character.isWhitespace(cp)) {
                    if (!out.isEmpty()) {
                        pendingSpace = true;
                    }
                    continue;
                }
                if (pendingSpace) {
                    out.append(' ');
                    pendingSpace = false;
                }
                out.append(isGlyphSupported(font, cache, cp) ? new String(Character.toChars(cp)) : "?");
            }
            return out.toString();
        }

        /**
         * Preserves deliberate spacing produced by multiline word wrapping (for example, tab
         * expansion) while guaranteeing that stray line breaks or control characters can never
         * reach PDFBox font encoding in single-line calls.
         */
        private String guardLineControlChars(PDFont font, String raw) {
            if (raw == null || raw.isEmpty()) {
                return "";
            }
            Map<Integer, Boolean> cache = glyphSupportCache.computeIfAbsent(font, ignored -> new HashMap<>());
            StringBuilder out = new StringBuilder(raw.length());
            for (int i = 0; i < raw.length(); ) {
                int cp = raw.codePointAt(i);
                i += Character.charCount(cp);
                if (cp == '\r' || cp == '\n' || cp == '\t'
                        || cp == '\u2028' || cp == '\u2029'
                        || Character.isISOControl(cp)) {
                    out.append(' ');
                    continue;
                }
                out.append(isGlyphSupported(font, cache, cp) ? new String(Character.toChars(cp)) : "?");
            }
            return out.toString();
        }

        private String sanitize(PDFont font, String raw) {
            if (raw == null || raw.isEmpty()) {
                return "";
            }
            Map<Integer, Boolean> cache = glyphSupportCache.computeIfAbsent(font, ignored -> new HashMap<>());
            StringBuilder out = new StringBuilder(raw.length());
            for (int i = 0; i < raw.length(); ) {
                int cp = raw.codePointAt(i);
                i += Character.charCount(cp);
                if (cp == '\r') {
                    continue;
                }
                if (cp == '\n' || cp == '\u2028' || cp == '\u2029') {
                    out.append('\n');
                    continue;
                }
                if (cp == '\t') {
                    out.append("    ");
                    continue;
                }
                if (cp < 0x20 || cp == 0x7F || Character.isISOControl(cp)) {
                    continue;
                }
                out.append(isGlyphSupported(font, cache, cp) ? new String(Character.toChars(cp)) : "?");
            }
            return out.toString();
        }

        private boolean isGlyphSupported(PDFont font, Map<Integer, Boolean> cache, int cp) {
            return cache.computeIfAbsent(cp, codePoint -> {
                String s = new String(Character.toChars(codePoint));
                try {
                    font.encode(s);
                    return true;
                } catch (IllegalArgumentException | IOException ex) {
                    return false;
                }
            });
        }
    }
}
