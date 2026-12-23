package com.runweave.worker.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.artifact.Artifact;
import com.runweave.artifact.ArtifactRepository;
import com.runweave.artifact.ArtifactService;
import com.runweave.artifact.ArtifactStorageProperties;
import com.runweave.common.domain.JobType;
import com.runweave.job.JobRepository;
import com.runweave.worker.JobLogService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobHandlerRegistryAndHandlersTest {

    @TempDir
    Path tempArtifactsDir;

    private JobLogService jobLogService;
    private ArtifactRepository artifactRepository;
    private ArtifactService artifactService;
    private DataSyncJobHandler dataSyncHandler;
    private ReportGenerationJobHandler reportHandler;
    private JobHandlerRegistry registry;

    @BeforeEach
    void setUp() {
        jobLogService = mock(JobLogService.class);
        artifactRepository = mock(ArtifactRepository.class);
        when(artifactRepository.saveAndFlush(any(Artifact.class))).thenAnswer(inv -> {
            Artifact artifact = inv.getArgument(0);
            Artifact spied = spy(artifact);
            when(spied.getId()).thenReturn(UUID.randomUUID());
            return spied;
        });
        ArtifactStorageProperties storageProperties = new ArtifactStorageProperties(
                tempArtifactsDir.toString(), Duration.ofHours(1), Duration.ofHours(24), 300_000L);
        artifactService = new ArtifactService(artifactRepository, mock(JobRepository.class), storageProperties);
        dataSyncHandler = new DataSyncJobHandler(jobLogService);
        reportHandler = new ReportGenerationJobHandler(jobLogService, artifactService, new ObjectMapper());
        registry = new JobHandlerRegistry(List.of(dataSyncHandler, reportHandler));
    }

    @Test
    void registryResolvesSupportedTypesAndRejectsUnsupportedTypes() {
        assertThat(registry.supports(JobType.DATA_SYNC)).isTrue();
        assertThat(registry.supports(JobType.REPORT_GENERATION)).isTrue();
        assertThat(registry.supports(JobType.HTTP_WEBHOOK)).isFalse();
        assertThat(registry.supports(null)).isFalse();
        assertThat(registry.getSupportedTypes()).containsExactlyInAnyOrder(
                JobType.DATA_SYNC, JobType.REPORT_GENERATION);

        assertThat(registry.getHandler(JobType.DATA_SYNC)).isSameAs(dataSyncHandler);
        assertThat(registry.getHandler(JobType.REPORT_GENERATION)).isSameAs(reportHandler);

        assertThatThrownBy(() -> registry.getHandler(JobType.HTTP_WEBHOOK))
                .isInstanceOf(UnsupportedJobTypeException.class)
                .hasMessageContaining("HTTP_WEBHOOK");
        assertThatThrownBy(() -> registry.getHandler(null))
                .isInstanceOf(UnsupportedJobTypeException.class);
    }

    @Test
    void registryRejectsDuplicateHandlersForSameJobType() {
        JobHandler duplicate = new DataSyncJobHandler(jobLogService);
        assertThatThrownBy(() -> new JobHandlerRegistry(List.of(dataSyncHandler, duplicate)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate JobHandler")
                .hasMessageContaining("DATA_SYNC");
    }

    @Test
    void dataSyncHandlerProducesDeterministicSuccessAndFailure() throws Exception {
        JobExecutionContext successCtx = new JobExecutionContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                1,
                Map.of("source", "crm", "destination", "warehouse", "recordCount", 120, "batchSize", 50)
        );

        JobExecutionResult successResult = dataSyncHandler.execute(successCtx);
        assertThat(successResult.success()).isTrue();
        assertThat(successResult.errorMessage()).isNull();
        assertThat(successResult.retryable()).isFalse();
        assertThat(successResult.resultSummary())
                .containsEntry("mode", "SIMULATED")
                .containsEntry("source", "crm")
                .containsEntry("destination", "warehouse")
                .containsEntry("recordsProcessed", 120)
                .containsEntry("batchesCompleted", 3)
                .containsKey("checksum");

        JobExecutionContext failureCtx = new JobExecutionContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                2,
                Map.of(
                        "source", "crm",
                        "destination", "warehouse",
                        "simulateFailure", true,
                        "retryable", false,
                        "failureReason", "Simulated schema mismatch"
                )
        );

        JobExecutionResult failureResult = dataSyncHandler.execute(failureCtx);
        assertThat(failureResult.success()).isFalse();
        assertThat(failureResult.retryable()).isFalse();
        assertThat(failureResult.errorMessage()).isEqualTo("Simulated schema mismatch");
        assertThat(failureResult.resultSummary()).isEmpty();
        verify(jobLogService, atLeastOnce()).errorBestEffort(eq(failureCtx.executionId()), anyString(), anyMap());
    }

    @Test
    void dataSyncHandlerUsesDefaultsAndHandlesZeroRecordsAndSimulatedFailureWithZeroRecords() throws Exception {
        JobExecutionContext defaultCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "src", "destination", "dst")
        );
        JobExecutionResult defaultRes = dataSyncHandler.execute(defaultCtx);
        assertThat(defaultRes.success()).isTrue();
        assertThat(defaultRes.resultSummary())
                .containsEntry("recordsProcessed", 250)
                .containsEntry("batchesCompleted", 3);

        JobExecutionContext zeroCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "src", "destination", "dst", "recordCount", 0)
        );
        JobExecutionResult zeroRes = dataSyncHandler.execute(zeroCtx);
        assertThat(zeroRes.success()).isTrue();
        assertThat(zeroRes.resultSummary())
                .containsEntry("recordsProcessed", 0)
                .containsEntry("batchesCompleted", 0);

        JobExecutionContext zeroFailCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "src", "destination", "dst", "recordCount", 0,
                        "simulateFailure", true, "failureReason", "Zero-record fail password=secret99")
        );
        JobExecutionResult zeroFailRes = dataSyncHandler.execute(zeroFailCtx);
        assertThat(zeroFailRes.success()).isFalse();
        assertThat(zeroFailRes.retryable()).isTrue();
        assertThat(zeroFailRes.errorMessage()).doesNotContain("secret99").contains("[REDACTED]");
    }

    @Test
    void reportGenerationHandlerProducesDeterministicSuccessAndFailure() throws Exception {
        UUID executionId = UUID.randomUUID();
        JobExecutionContext successCtx = new JobExecutionContext(
                UUID.randomUUID(),
                executionId,
                1,
                Map.of("reportType", "Audit Trail", "format", "csv", "sections", List.of("summary", "details"))
        );

        JobExecutionResult result = reportHandler.execute(successCtx);
        assertThat(result.success()).isTrue();
        assertThat(result.resultSummary())
                .containsEntry("reportType", "Audit Trail")
                .containsEntry("format", "CSV")
                .containsEntry("contentType", "text/csv")
                .containsEntry("sectionsGenerated", 2)
                .containsEntry("artifactName", "report-audit-trail-" + executionId + ".csv")
                .containsKeys("artifactId", "fileSize", "sha256Checksum")
                .doesNotContainKey("mode")
                .doesNotContainKey("downloadUrl");

        JobExecutionContext failureCtx = new JobExecutionContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                1,
                Map.of("reportType", "Daily Summary", "simulateFailure", true)
        );

        JobExecutionResult failureResult = reportHandler.execute(failureCtx);
        assertThat(failureResult.success()).isFalse();
        assertThat(failureResult.retryable()).isTrue();
        assertThat(failureResult.errorMessage()).isEqualTo("Report generation failed");
    }

    @Test
    void handlersRejectInvalidPayloads() {
        JobExecutionContext missingSource = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("destination", "warehouse"));
        assertThatThrownBy(() -> dataSyncHandler.execute(missingSource))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("source");

        JobExecutionContext badBatchSize = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "crm", "destination", "warehouse", "batchSize", 0));
        assertThatThrownBy(() -> dataSyncHandler.execute(badBatchSize))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("batchSize");

        JobExecutionContext badReportFormat = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "format", "XLSX"));
        assertThatThrownBy(() -> reportHandler.execute(badReportFormat))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("format");

        JobExecutionContext emptySections = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily", "sections", List.of()));
        assertThatThrownBy(() -> reportHandler.execute(emptySections))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("sections");
    }

    @Test
    void numericValidationRejectsOverflowPrecisionAndNonFiniteValues() {
        List<Object> badNumbers = List.of(
                Long.MAX_VALUE,
                4_294_967_297L,
                -1,
                0,
                10_001,
                12.5d,
                Double.NaN,
                Double.POSITIVE_INFINITY,
                Double.NEGATIVE_INFINITY,
                BigInteger.valueOf(Long.MAX_VALUE),
                new BigDecimal("10.25"),
                new BigDecimal("9999999999999")
        );

        for (Object bad : badNumbers) {
            JobExecutionContext ctx = new JobExecutionContext(
                    UUID.randomUUID(), UUID.randomUUID(), 1,
                    Map.of("source", "crm", "destination", "warehouse", "batchSize", bad));
            assertThatThrownBy(() -> dataSyncHandler.execute(ctx))
                    .as("Expected InvalidJobPayloadException for batchSize=%s", bad)
                    .isInstanceOf(InvalidJobPayloadException.class);
        }

        for (Object badSections : List.of(0, -1, 51, List.of("ok", " "), List.of(123))) {
            JobExecutionContext ctx = new JobExecutionContext(
                    UUID.randomUUID(), UUID.randomUUID(), 1,
                    Map.of("reportType", "Daily", "sections", badSections));
            assertThatThrownBy(() -> reportHandler.execute(ctx))
                    .as("Expected InvalidJobPayloadException for sections=%s", badSections)
                    .isInstanceOf(InvalidJobPayloadException.class);
        }
    }

    @Test
    void handlersRespectCooperativeInterruption() {
        JobExecutionContext dataSyncCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "crm", "destination", "warehouse"));
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> dataSyncHandler.execute(dataSyncCtx))
                    .isInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
        verify(jobLogService).warnBestEffort(eq(dataSyncCtx.executionId()), any());

        JobExecutionContext reportCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("reportType", "Daily"));
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> reportHandler.execute(reportCtx))
                    .isInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
        verify(jobLogService).warnBestEffort(eq(reportCtx.executionId()), any());
    }

    @Test
    void handlersInterruptCooperativelyDuringSimulatedDelay() throws Exception {
        JobExecutionContext delayedCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "crm", "destination", "warehouse",
                        "recordCount", 100, "batchSize", 50, "simulateStepDelayMs", 2000)
        );
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptFlagAfterThrow = new AtomicBoolean(false);

        Thread worker = new Thread(() -> {
            started.countDown();
            try {
                dataSyncHandler.execute(delayedCtx);
            } catch (InterruptedException e) {
                thrown.set(e);
                interruptFlagAfterThrow.set(Thread.currentThread().isInterrupted());
            }
        });
        worker.start();
        assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);
        worker.interrupt();
        worker.join(3000);

        assertThat(thrown.get()).isInstanceOf(InterruptedException.class);
        assertThat(interruptFlagAfterThrow.get()).isTrue();
    }

    @Test
    void dataSyncHandlerRespondsCooperativelyToExecutionControlCancellationDuringStepDelay() throws Exception {
        ExecutionControl control = ExecutionControl.withTimeout(Duration.ofSeconds(10));
        JobExecutionContext delayedCtx = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("source", "crm", "destination", "warehouse",
                        "recordCount", 100, "batchSize", 50, "simulateStepDelayMs", 5000),
                control
        );
        CountDownLatch entered = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();

        Thread worker = new Thread(() -> {
            entered.countDown();
            try {
                dataSyncHandler.execute(delayedCtx);
            } catch (InterruptedException e) {
                thrown.set(e);
            }
        });
        worker.start();
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        control.cancel(CancellationReason.LEASE_LOST);
        worker.join(3000);

        assertThat(worker.isAlive()).isFalse();
        assertThat(thrown.get()).isInstanceOf(InterruptedException.class);
        assertThat(control.listenerCount()).isZero();
    }
}

