package com.runweave.worker.handler;

import com.runweave.common.domain.JobType;

/**
 * Thrown when no {@link JobHandler} is registered for a requested {@link JobType}.
 */
public class UnsupportedJobTypeException extends RuntimeException {

    private final JobType jobType;

    public UnsupportedJobTypeException(JobType jobType) {
        super("No JobHandler registered for job type: " + jobType);
        this.jobType = jobType;
    }

    public JobType getJobType() {
        return jobType;
    }
}

