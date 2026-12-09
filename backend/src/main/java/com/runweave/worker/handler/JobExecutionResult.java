package com.runweave.worker.handler;

import com.runweave.common.security.LogRedactor;

import java.util.Map;

/**
 * Deeply immutable outcome returned by a {@link JobHandler}.
 */
public record JobExecutionResult(
        boolean success,
        Map<String, Object> resultSummary,
        String errorMessage,
        boolean retryable
) {

    public JobExecutionResult {
        resultSummary = JobPayloadSupport.deepFreezeMap(resultSummary, "resultSummary");
        if (success) {
            errorMessage = null;
            retryable = false;
        } else if (errorMessage == null || errorMessage.isBlank()) {
            errorMessage = "Job execution failed";
        } else {
            errorMessage = LogRedactor.redact(errorMessage);
        }
    }

    public static JobExecutionResult success(Map<String, Object> resultSummary) {
        return new JobExecutionResult(true, resultSummary, null, false);
    }

    public static JobExecutionResult failure(String errorMessage) {
        return new JobExecutionResult(false, Map.of(), errorMessage, true);
    }

    public static JobExecutionResult failure(String errorMessage, boolean retryable) {
        return new JobExecutionResult(false, Map.of(), errorMessage, retryable);
    }

    public static JobExecutionResult nonRetryableFailure(String errorMessage) {
        return new JobExecutionResult(false, Map.of(), errorMessage, false);
    }
}

