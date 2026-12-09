package com.runweave.worker.handler;

import java.util.Objects;

/**
 * Immutable snapshot of an {@link ExecutionControl} cancellation's reason and origin.
 */
public record CancellationInfo(
        CancellationReason reason,
        CancellationSource source
) {

    public CancellationInfo {
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(source, "source must not be null");
    }
}
