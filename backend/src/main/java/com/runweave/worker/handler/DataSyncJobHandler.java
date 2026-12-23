package com.runweave.worker.handler;

import com.runweave.common.domain.JobType;
import com.runweave.worker.JobLogService;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Deterministic demo/simulation handler for {@link JobType#DATA_SYNC}.
 * Does not perform real external data synchronization.
 *
 * <p><strong>Input payload contract:</strong>
 * <ul>
 *   <li>{@code source} (String, required, non-blank)</li>
 *   <li>{@code destination} (String, required, non-blank)</li>
 *   <li>{@code recordCount} (Integer, optional, default 250, range 0..1000000)</li>
 *   <li>{@code batchSize} (Integer, optional, default 100, range 1..10000)</li>
 *   <li>{@code simulateFailure} (Boolean, optional, default false)</li>
 *   <li>{@code retryable} (Boolean, optional, default true when {@code simulateFailure} is true)</li>
 *   <li>{@code failureReason} (String, optional)</li>
 *   <li>{@code simulateStepDelayMs} (Integer, optional, default 0, range 0..5000)</li>
 * </ul>
 *
 * <p><strong>Output {@code resultSummary} contract:</strong>
 * {@code mode="SIMULATED"}, {@code source}, {@code destination},
 * {@code recordsProcessed}, {@code batchesCompleted}, {@code checksum}.
 */
@Component
@Profile({"worker", "all"})
public class DataSyncJobHandler implements JobHandler {

    private static final int DEFAULT_RECORD_COUNT = 250;
    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final int MAX_RECORD_COUNT = 1_000_000;
    private static final int MAX_BATCH_SIZE = 10_000;
    private static final int MAX_STEP_DELAY_MS = 5_000;

    private final JobLogService jobLogService;

    public DataSyncJobHandler(JobLogService jobLogService) {
        this.jobLogService = Objects.requireNonNull(jobLogService, "jobLogService must not be null");
    }

    @Override
    public JobType getSupportedType() {
        return JobType.DATA_SYNC;
    }

    @Override
    public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
        Objects.requireNonNull(context, "context must not be null");
        checkCancellationOrInterruption(context);

        Map<String, Object> payload = context.payload();
        String source = JobPayloadSupport.requireNonBlankString(payload, "source");
        String destination = JobPayloadSupport.requireNonBlankString(payload, "destination");
        int recordCount = JobPayloadSupport.optionalInt(payload, "recordCount", DEFAULT_RECORD_COUNT, 0, MAX_RECORD_COUNT);
        int batchSize = JobPayloadSupport.optionalInt(payload, "batchSize", DEFAULT_BATCH_SIZE, 1, MAX_BATCH_SIZE);
        boolean simulateFailure = JobPayloadSupport.optionalBoolean(payload, "simulateFailure", false);
        boolean retryable = JobPayloadSupport.optionalBoolean(payload, "retryable", true);
        String failureReason = JobPayloadSupport.optionalString(payload, "failureReason", "Simulated data sync failure");
        int stepDelayMs = JobPayloadSupport.optionalInt(payload, "simulateStepDelayMs", 0, 0, MAX_STEP_DELAY_MS);

        jobLogService.infoBestEffort(context.executionId(),
                "Starting simulated data sync from '" + source + "' to '" + destination + "'",
                Map.of(
                        "jobId", context.jobId().toString(),
                        "attemptNumber", context.attemptNumber(),
                        "source", source,
                        "destination", destination,
                        "recordCount", recordCount,
                        "batchSize", batchSize
                ));

        int totalBatches = recordCount == 0 ? 0 : (int) Math.ceil((double) recordCount / batchSize);
        int processed = 0;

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
            for (int batch = 1; batch <= totalBatches; batch++) {
                checkCancellationOrInterruption(context);
                if (stepDelayMs > 0) {
                    try {
                        Thread.sleep(stepDelayMs);
                    } catch (InterruptedException e) {
                        jobLogService.warnBestEffort(context.executionId(),
                                "Simulated data sync interrupted at batch " + batch + " of " + totalBatches);
                        if (!context.executionControl().deadlineExceeded()) {
                            Thread.currentThread().interrupt();
                        }
                        throw e;
                    }
                    checkCancellationOrInterruption(context);
                }
                int remaining = recordCount - processed;
                processed += Math.min(batchSize, remaining);

                if (simulateFailure && batch == 1) {
                    jobLogService.errorBestEffort(context.executionId(),
                            "Simulated data sync failed: " + failureReason,
                            Map.of("batch", batch, "retryable", retryable));
                    return JobExecutionResult.failure(failureReason, retryable);
                }
            }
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
                throw new IllegalStateException("Unexpected error closing ExecutionControl listener", ex);
            }
        }

        if (simulateFailure) {
            jobLogService.errorBestEffort(context.executionId(),
                    "Simulated data sync failed: " + failureReason,
                    Map.of("retryable", retryable));
            return JobExecutionResult.failure(failureReason, retryable);
        }

        String checksum = computeChecksum(source + ":" + destination + ":" + processed);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("mode", "SIMULATED");
        summary.put("source", source);
        summary.put("destination", destination);
        summary.put("recordsProcessed", processed);
        summary.put("batchesCompleted", totalBatches);
        summary.put("checksum", checksum);

        jobLogService.infoBestEffort(context.executionId(),
                "Completed simulated data sync (" + processed + " records in " + totalBatches + " batches)",
                summary);

        return JobExecutionResult.success(summary);
    }

    private void checkCancellationOrInterruption(JobExecutionContext context) throws InterruptedException {
        if (Thread.interrupted()) {
            try {
                jobLogService.warnBestEffort(context.executionId(), "Simulated data sync interrupted before completion");
            } finally {
                if (!context.executionControl().deadlineExceeded()) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new InterruptedException("DataSyncJobHandler interrupted for execution " + context.executionId());
        }
        ExecutionControl control = context.executionControl();
        if (control.isExpired() || control.isCancelled()) {
            String reason = control.cancellationReason()
                    .map(Enum::name)
                    .orElse("CANCELLED");
            jobLogService.warnBestEffort(context.executionId(),
                    "Simulated data sync cancelled (" + reason + ") before completion");
            throw new InterruptedException(
                    "DataSyncJobHandler cancelled (" + reason + ") for execution " + context.executionId());
        }
    }

    private static String computeChecksum(String input) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}

