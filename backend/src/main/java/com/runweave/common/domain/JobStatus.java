package com.runweave.common.domain;

public enum JobStatus {
    PENDING,
    QUEUED,
    RUNNING,
    RETRY_SCHEDULED,
    COMPLETED,
    DEAD_LETTER,
    CANCELLED
}
