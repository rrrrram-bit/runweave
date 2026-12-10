package com.runweave.worker;

/**
 * Outcome of a fenced {@link JobExecutionFinalizer} transaction.
 */
public enum FinalizationOutcome {
    COMPLETED,
    FAILED_RETRY_SCHEDULED,
    FAILED_DEAD_LETTERED,
    TIMED_OUT_RETRY_SCHEDULED,
    TIMED_OUT_DEAD_LETTERED,
    FENCED_OUT
}
