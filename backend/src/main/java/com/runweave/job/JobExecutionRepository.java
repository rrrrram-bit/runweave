package com.runweave.job;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobExecutionRepository extends JpaRepository<JobExecution, UUID> {
    List<JobExecution> findByJobIdOrderByAttemptNumberDesc(UUID jobId);

    Page<JobExecution> findByJobIdOrderByAttemptNumberDesc(UUID jobId, Pageable pageable);

    @Query("SELECT COALESCE(MAX(e.attemptNumber), 0) + 1 FROM JobExecution e WHERE e.jobId = :jobId")
    int findNextAttemptNumber(@Param("jobId") UUID jobId);

    @Query(value = "SELECT * FROM job_executions WHERE id = :executionId FOR UPDATE", nativeQuery = true)
    Optional<JobExecution> lockByIdForUpdate(@Param("executionId") UUID executionId);

    @Modifying
    @Query(value = """
            UPDATE job_executions
            SET status = 'SUCCEEDED',
                result_summary = CAST(:resultSummaryJson AS jsonb),
                error_message = NULL,
                finished_at = clock_timestamp(),
                duration_ms = GREATEST(0, CAST(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000 AS BIGINT))
            WHERE id = :executionId
              AND job_id = :jobId
              AND worker_id = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
            """, nativeQuery = true)
    int markSucceededFenced(@Param("executionId") UUID executionId,
                            @Param("jobId") UUID jobId,
                            @Param("workerId") String workerId,
                            @Param("leaseEpoch") long leaseEpoch,
                            @Param("leaseToken") UUID leaseToken,
                            @Param("resultSummaryJson") String resultSummaryJson);

    @Modifying
    @Query(value = """
            UPDATE job_executions
            SET status = :terminalStatus,
                error_message = :errorMessage,
                finished_at = clock_timestamp(),
                duration_ms = GREATEST(0, CAST(EXTRACT(EPOCH FROM (clock_timestamp() - started_at)) * 1000 AS BIGINT))
            WHERE id = :executionId
              AND job_id = :jobId
              AND worker_id = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
            """, nativeQuery = true)
    int markFailedOrTimedOutFenced(@Param("executionId") UUID executionId,
                                     @Param("jobId") UUID jobId,
                                     @Param("workerId") String workerId,
                                     @Param("leaseEpoch") long leaseEpoch,
                                     @Param("leaseToken") UUID leaseToken,
                                     @Param("terminalStatus") String terminalStatus,
                                     @Param("errorMessage") String errorMessage);

    @Modifying
    @Query(value = "DELETE FROM job_executions WHERE job_id IN (:jobIds)", nativeQuery = true)
    int deleteByJobIdInNative(@Param("jobIds") List<UUID> jobIds);
}
