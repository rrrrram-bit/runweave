package com.runweave.worker.handler;

import com.runweave.common.domain.JobType;

/**
 * Contract for executing a single {@link JobType} outside of any database transaction.
 */
public interface JobHandler {

    /**
     * Returns the single {@link JobType} handled by this implementation.
     */
    JobType getSupportedType();

    /**
     * Executes the job using the provided immutable context.
     *
     * @throws InvalidJobPayloadException if the job payload does not satisfy the handler contract
     * @throws InterruptedException if execution is cooperatively cancelled via thread interruption
     */
    JobExecutionResult execute(JobExecutionContext context) throws InterruptedException;
}

