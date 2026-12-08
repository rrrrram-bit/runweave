package com.runweave.dlq;

import jakarta.persistence.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "dead_letter_jobs")
public class DeadLetterJob {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @Column(name = "last_execution_id")
    private UUID lastExecutionId;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "job_snapshot", nullable = false, columnDefinition = "jsonb")
    private Map<String, Object> jobSnapshot;

    @Column(name = "failure_reason", nullable = false)
    private String failureReason;

    @Column(name = "stack_trace")
    private String stackTrace;

    @Column(name = "total_attempts", nullable = false)
    private int totalAttempts;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt = Instant.now();

    @Column(name = "reprocessed_at")
    private Instant reprocessedAt;

    @Column(name = "reprocessed_by")
    private UUID reprocessedBy;

    public UUID getId() { return id; }
    public UUID getJobId() { return jobId; }
    public void setJobId(UUID jobId) { this.jobId = jobId; }
    public UUID getLastExecutionId() { return lastExecutionId; }
    public void setLastExecutionId(UUID lastExecutionId) { this.lastExecutionId = lastExecutionId; }
    public Map<String, Object> getJobSnapshot() { return jobSnapshot; }
    public void setJobSnapshot(Map<String, Object> jobSnapshot) { this.jobSnapshot = jobSnapshot; }
    public String getFailureReason() { return failureReason; }
    public void setFailureReason(String failureReason) { this.failureReason = failureReason; }
    public String getStackTrace() { return stackTrace; }
    public void setStackTrace(String stackTrace) { this.stackTrace = stackTrace; }
    public int getTotalAttempts() { return totalAttempts; }
    public void setTotalAttempts(int totalAttempts) { this.totalAttempts = totalAttempts; }
    public Instant getFailedAt() { return failedAt; }
    public void setFailedAt(Instant failedAt) { this.failedAt = failedAt; }
    public Instant getReprocessedAt() { return reprocessedAt; }
    public void setReprocessedAt(Instant reprocessedAt) { this.reprocessedAt = reprocessedAt; }
    public UUID getReprocessedBy() { return reprocessedBy; }
    public void setReprocessedBy(UUID reprocessedBy) { this.reprocessedBy = reprocessedBy; }
}
