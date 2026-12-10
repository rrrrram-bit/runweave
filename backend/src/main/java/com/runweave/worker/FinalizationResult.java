package com.runweave.worker;

import java.util.Objects;
import java.util.UUID;

/**
 * Immutable summary of a fenced execution finalization attempt.
 */
public record FinalizationResult(
        FinalizationOutcome outcome,
        UUID jobId,
        UUID executionId,
        boolean fencedOut
) {

    public FinalizationResult {
        Objects.requireNonNull(outcome, "outcome must not be null");
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(executionId, "executionId must not be null");
    }

    public static FinalizationResult of(FinalizationOutcome outcome, ClaimedJob claim) {
        return new FinalizationResult(
                outcome,
                claim.jobId(),
                claim.executionId(),
                outcome == FinalizationOutcome.FENCED_OUT
        );
    }
}
