package com.runweave.job;

import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobRepository extends JpaRepository<Job, UUID> {

    Optional<Job> findByCreatedByAndIdempotencyKey(UUID createdBy, String idempotencyKey);

    @Query("""
            SELECT j FROM Job j
            WHERE (:createdBy IS NULL OR j.createdBy = :createdBy)
              AND (:status IS NULL OR j.status = :status)
              AND (:priority IS NULL OR j.priority = :priority)
              AND (:jobType IS NULL OR j.jobType = :jobType)
            """)
    Page<Job> searchJobs(@Param("createdBy") UUID createdBy,
                         @Param("status") JobStatus status,
                         @Param("priority") JobPriority priority,
                         @Param("jobType") JobType jobType,
                         Pageable pageable);

    @Query("SELECT j.status, COUNT(j) FROM Job j WHERE j.createdBy = :userId GROUP BY j.status")
    List<Object[]> countByStatusForUser(@Param("userId") UUID userId);

    @Query("SELECT j.status, COUNT(j) FROM Job j GROUP BY j.status")
    List<Object[]> countByStatusGlobal();

    @Query(value = """
            SELECT * FROM jobs
            WHERE status IN ('PENDING', 'RETRY_SCHEDULED') AND next_run_at <= clock_timestamp()
            ORDER BY next_run_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Job> findDueDelayedOrRetryJobs(@Param("batchSize") int batchSize);

    @Query("SELECT j.id FROM Job j WHERE j.id IN :ids AND j.status = 'QUEUED' AND j.activeExecutionId IS NULL")
    List<UUID> findQueuedUnclaimedIds(@Param("ids") Collection<UUID> ids);

    @Query("SELECT j.id FROM Job j WHERE j.id IN :ids AND j.status IN ('PENDING', 'RETRY_SCHEDULED')")
    List<UUID> findDelayedOrRetryIds(@Param("ids") Collection<UUID> ids);

    @Query(value = """
            SELECT j.* FROM jobs j
            WHERE j.status = 'QUEUED'
              AND j.active_execution_id IS NULL
              AND j.updated_at < :staleCutoff
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_events o
                  WHERE o.aggregate_id = j.id AND o.status IN ('PENDING', 'PROCESSING')
              )
            ORDER BY j.updated_at ASC
            LIMIT :batchSize
            """, nativeQuery = true)
    List<Job> findStaleQueuedJobsForReconciliation(@Param("staleCutoff") Instant staleCutoff,
                                                   @Param("batchSize") int batchSize);

    @Query(value = """
            SELECT id FROM jobs
            WHERE status = 'RUNNING' AND lease_expires_at <= clock_timestamp()
            ORDER BY lease_expires_at ASC
            LIMIT :batchSize
            """, nativeQuery = true)
    List<UUID> findExpiredRunningJobIds(@Param("batchSize") int batchSize);

    @Query(value = """
            SELECT * FROM jobs
            WHERE id = :jobId
              AND status = 'QUEUED'
              AND active_execution_id IS NULL
            FOR UPDATE
            """, nativeQuery = true)
    Optional<Job> lockForClaim(@Param("jobId") UUID jobId);

    @Query(value = """
            SELECT * FROM jobs
            WHERE status = 'QUEUED'
              AND active_execution_id IS NULL
            ORDER BY CASE priority
                WHEN 'CRITICAL' THEN 0
                WHEN 'HIGH' THEN 1
                WHEN 'NORMAL' THEN 2
                WHEN 'LOW' THEN 3
                ELSE 4
            END ASC,
            created_at ASC,
            id ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    Optional<Job> lockNextQueuedJob();

    @Query("SELECT j.leaseExpiresAt FROM Job j WHERE j.id = :jobId")
    Optional<Instant> findLeaseExpiresAtById(@Param("jobId") UUID jobId);

    @Query(value = """
            SELECT * FROM jobs
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_epoch = :leaseEpoch
            FOR UPDATE
            """, nativeQuery = true)
    Optional<Job> lockForReaper(@Param("jobId") UUID jobId,
                                @Param("executionId") UUID executionId,
                                @Param("leaseEpoch") long leaseEpoch);

    @Query(value = """
            SELECT (status = 'RUNNING' AND lease_expires_at <= clock_timestamp())
            FROM jobs
            WHERE id = :jobId
            """, nativeQuery = true)
    Boolean isLeaseStillExpired(@Param("jobId") UUID jobId);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'RUNNING',
                active_execution_id = :executionId,
                lease_owner = :workerId,
                lease_epoch = lease_epoch + 1,
                lease_token = :leaseToken,
                lease_expires_at = clock_timestamp() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND status = 'QUEUED'
              AND active_execution_id IS NULL
            """, nativeQuery = true)
    int claimJob(@Param("jobId") UUID jobId,
                 @Param("executionId") UUID executionId,
                 @Param("workerId") String workerId,
                 @Param("leaseToken") UUID leaseToken,
                 @Param("leaseDurationMs") long leaseDurationMs);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET lease_expires_at = clock_timestamp() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_epoch = :leaseEpoch
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int renewLease(@Param("jobId") UUID jobId,
                   @Param("executionId") UUID executionId,
                   @Param("leaseEpoch") long leaseEpoch,
                   @Param("leaseDurationMs") long leaseDurationMs);

    @Query(value = """
            UPDATE jobs
            SET lease_expires_at = clock_timestamp() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND status = 'RUNNING'
              AND active_execution_id = :executionId
              AND lease_owner = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND lease_expires_at > clock_timestamp()
            RETURNING lease_expires_at
            """, nativeQuery = true)
    Optional<Instant> renewLeaseFenced(@Param("jobId") UUID jobId,
                                       @Param("executionId") UUID executionId,
                                       @Param("workerId") String workerId,
                                       @Param("leaseEpoch") long leaseEpoch,
                                       @Param("leaseToken") UUID leaseToken,
                                       @Param("leaseDurationMs") long leaseDurationMs);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'COMPLETED',
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_epoch = :leaseEpoch
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int markCompletedFenced(@Param("jobId") UUID jobId,
                            @Param("executionId") UUID executionId,
                            @Param("leaseEpoch") long leaseEpoch);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'RETRY_SCHEDULED',
                retry_count = retry_count + 1,
                next_run_at = :nextRunAt,
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_epoch = :leaseEpoch
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int markRetryScheduledFenced(@Param("jobId") UUID jobId,
                                 @Param("executionId") UUID executionId,
                                 @Param("leaseEpoch") long leaseEpoch,
                                 @Param("nextRunAt") Instant nextRunAt);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'DEAD_LETTER',
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_epoch = :leaseEpoch
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int markDeadLetterFenced(@Param("jobId") UUID jobId,
                             @Param("executionId") UUID executionId,
                             @Param("leaseEpoch") long leaseEpoch);

    @Query(value = "SELECT * FROM jobs WHERE id = :jobId FOR UPDATE", nativeQuery = true)
    Optional<Job> lockByIdForFinalization(@Param("jobId") UUID jobId);

    @Query(value = "SELECT clock_timestamp()", nativeQuery = true)
    Instant currentDatabaseTimestamp();

    @Query(value = """
            SELECT (
                status = 'RUNNING'
                AND active_execution_id = :executionId
                AND lease_owner = :workerId
                AND lease_epoch = :leaseEpoch
                AND lease_token = :leaseToken
                AND lease_expires_at > clock_timestamp()
            )
            FROM jobs
            WHERE id = :jobId
            """, nativeQuery = true)
    Boolean isLeaseCurrentlyValid(@Param("jobId") UUID jobId,
                                  @Param("executionId") UUID executionId,
                                  @Param("workerId") String workerId,
                                  @Param("leaseEpoch") long leaseEpoch,
                                  @Param("leaseToken") UUID leaseToken);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'COMPLETED',
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_owner = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int markCompletedFenced(@Param("jobId") UUID jobId,
                            @Param("executionId") UUID executionId,
                            @Param("workerId") String workerId,
                            @Param("leaseEpoch") long leaseEpoch,
                            @Param("leaseToken") UUID leaseToken);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'RETRY_SCHEDULED',
                retry_count = retry_count + 1,
                next_run_at = :nextRunAt,
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_owner = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int markRetryScheduledFenced(@Param("jobId") UUID jobId,
                                 @Param("executionId") UUID executionId,
                                 @Param("workerId") String workerId,
                                 @Param("leaseEpoch") long leaseEpoch,
                                 @Param("leaseToken") UUID leaseToken,
                                 @Param("nextRunAt") Instant nextRunAt);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'DEAD_LETTER',
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_owner = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
              AND lease_expires_at > clock_timestamp()
            """, nativeQuery = true)
    int markDeadLetterFenced(@Param("jobId") UUID jobId,
                             @Param("executionId") UUID executionId,
                             @Param("workerId") String workerId,
                             @Param("leaseEpoch") long leaseEpoch,
                             @Param("leaseToken") UUID leaseToken);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'RETRY_SCHEDULED',
                retry_count = retry_count + 1,
                next_run_at = :nextRunAt,
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_owner = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
              AND lease_expires_at <= clock_timestamp()
            """, nativeQuery = true)
    int markRetryScheduledExpiredFenced(@Param("jobId") UUID jobId,
                                        @Param("executionId") UUID executionId,
                                        @Param("workerId") String workerId,
                                        @Param("leaseEpoch") long leaseEpoch,
                                        @Param("leaseToken") UUID leaseToken,
                                        @Param("nextRunAt") Instant nextRunAt);

    @Modifying
    @Query(value = """
            UPDATE jobs
            SET status = 'DEAD_LETTER',
                next_run_at = NULL,
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND active_execution_id = :executionId
              AND lease_owner = :workerId
              AND lease_epoch = :leaseEpoch
              AND lease_token = :leaseToken
              AND status = 'RUNNING'
              AND lease_expires_at <= clock_timestamp()
            """, nativeQuery = true)
    int markDeadLetterExpiredFenced(@Param("jobId") UUID jobId,
                                    @Param("executionId") UUID executionId,
                                    @Param("workerId") String workerId,
                                    @Param("leaseEpoch") long leaseEpoch,
                                    @Param("leaseToken") UUID leaseToken);

    @Modifying(flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'QUEUED',
                retry_count = 0,
                next_run_at = NULL,
                active_execution_id = NULL,
                lease_owner = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = clock_timestamp()
            WHERE id = :jobId
              AND status = 'DEAD_LETTER'
              AND active_execution_id IS NULL
              AND lease_owner IS NULL
              AND lease_token IS NULL
              AND lease_expires_at IS NULL
            """, nativeQuery = true)
    int markReplayedFromDlq(@Param("jobId") UUID jobId);
}
