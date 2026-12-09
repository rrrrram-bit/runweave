package com.runweave.worker.handler;

/**
 * Reason why an {@link ExecutionControl} transitioned to cancelled state.
 */
public enum CancellationReason {
    EXPLICIT_CANCELLATION,
    DEADLINE_EXCEEDED,
    PARENT_CANCELLED,
    WORKER_SHUTDOWN,
    LEASE_LOST
}
