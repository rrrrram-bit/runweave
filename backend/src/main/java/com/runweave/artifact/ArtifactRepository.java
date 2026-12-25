package com.runweave.artifact;

import com.runweave.common.domain.ArtifactStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ArtifactRepository extends JpaRepository<Artifact, UUID> {

    Optional<Artifact> findByExecutionId(UUID executionId);

    Optional<Artifact> findByIdAndStatus(UUID id, ArtifactStatus status);

    boolean existsByStorageKey(String storageKey);

    List<Artifact> findByJobIdAndStatusOrderByCreatedAtDesc(UUID jobId, ArtifactStatus status);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE artifacts
            SET status = 'READY'
            WHERE execution_id = :executionId
              AND job_id = :jobId
              AND status = 'STAGED'
            """, nativeQuery = true)
    int promoteStagedToReady(@Param("executionId") UUID executionId,
                             @Param("jobId") UUID jobId);

    @Query(value = "SELECT * FROM artifacts WHERE id = :id FOR UPDATE SKIP LOCKED", nativeQuery = true)
    Optional<Artifact> lockByIdForUpdate(@Param("id") UUID id);

    @Query(value = """
            SELECT a.* FROM artifacts a
            JOIN jobs j ON j.id = a.job_id
            JOIN job_executions e ON e.id = a.execution_id AND e.job_id = a.job_id
            WHERE a.status = 'STAGED'
              AND e.status IN ('FAILED', 'TIMED_OUT')
              AND j.status <> 'RUNNING'
              AND j.active_execution_id IS DISTINCT FROM a.execution_id
              AND a.created_at < :cutoff
            ORDER BY a.created_at ASC, a.id ASC
            LIMIT :batchSize
            """, nativeQuery = true)
    List<Artifact> findAbandonedStagedArtifacts(@Param("cutoff") Instant cutoff,
                                                @Param("batchSize") int batchSize);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE artifacts
            SET status = 'DELETING',
                deleting_started_at = clock_timestamp()
            WHERE id = :id
              AND status = 'STAGED'
              AND created_at < :cutoff
            """, nativeQuery = true)
    int claimStagedAsDeleting(@Param("id") UUID id,
                              @Param("cutoff") Instant cutoff);

    @Query(value = """
            SELECT a.* FROM artifacts a
            JOIN jobs j ON j.id = a.job_id
            JOIN job_executions e ON e.id = a.execution_id AND e.job_id = a.job_id
            WHERE a.status = 'READY'
              AND a.created_at < :cutoff
              AND j.status <> 'RUNNING'
              AND j.active_execution_id IS DISTINCT FROM a.execution_id
              AND e.status <> 'RUNNING'
            ORDER BY a.created_at ASC, a.id ASC
            LIMIT :batchSize
            """, nativeQuery = true)
    List<Artifact> findExpiredReadyArtifacts(@Param("cutoff") Instant cutoff,
                                             @Param("batchSize") int batchSize);

    @Query(value = """
            SELECT a.* FROM artifacts a
            JOIN jobs j ON j.id = a.job_id
            JOIN users u ON u.id = j.created_by
            JOIN job_executions e ON e.id = a.execution_id AND e.job_id = a.job_id
            WHERE u.role = 'DEMO'
              AND a.status = 'READY'
              AND a.created_at < :cutoff
              AND j.status <> 'RUNNING'
              AND j.active_execution_id IS DISTINCT FROM a.execution_id
              AND e.status <> 'RUNNING'
            ORDER BY a.created_at ASC, a.id ASC
            LIMIT :batchSize
            """, nativeQuery = true)
    List<Artifact> findExpiredDemoReadyArtifacts(@Param("cutoff") Instant cutoff,
                                                 @Param("batchSize") int batchSize);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE artifacts
            SET status = 'DELETING',
                deleting_started_at = clock_timestamp()
            WHERE id = :id
              AND status = 'READY'
              AND created_at < :cutoff
            """, nativeQuery = true)
    int claimReadyAsDeleting(@Param("id") UUID id,
                             @Param("cutoff") Instant cutoff);

    @Query(value = """
            SELECT a.* FROM artifacts a
            JOIN jobs j ON j.id = a.job_id
            JOIN job_executions e ON e.id = a.execution_id AND e.job_id = a.job_id
            WHERE a.status = 'DELETING'
              AND (a.deleting_started_at IS NULL OR a.deleting_started_at < :staleCutoff)
              AND j.status <> 'RUNNING'
              AND j.active_execution_id IS DISTINCT FROM a.execution_id
              AND e.status <> 'RUNNING'
            ORDER BY a.deleting_started_at ASC NULLS FIRST, a.created_at ASC, a.id ASC
            LIMIT :batchSize
            """, nativeQuery = true)
    List<Artifact> findRecoverableDeletingArtifacts(@Param("staleCutoff") Instant staleCutoff,
                                                    @Param("batchSize") int batchSize);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE artifacts
            SET deleting_started_at = clock_timestamp()
            WHERE id = :id
              AND status = 'DELETING'
              AND (deleting_started_at IS NULL OR deleting_started_at < :staleCutoff)
            """, nativeQuery = true)
    int claimDeletingForRecovery(@Param("id") UUID id,
                                 @Param("staleCutoff") Instant staleCutoff);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE artifacts
            SET deleting_started_at = NULL
            WHERE id = :id
              AND status = 'DELETING'
            """, nativeQuery = true)
    int releaseDeletingClaim(@Param("id") UUID id);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            DELETE FROM artifacts
            WHERE id = :id
              AND status = 'DELETING'
            """, nativeQuery = true)
    int deleteDeletingById(@Param("id") UUID id);

    @Query(value = """
            SELECT EXISTS (
                SELECT 1 FROM job_executions e
                JOIN jobs j ON j.id = e.job_id
                WHERE e.job_id = :jobId
                  AND e.id = :executionId
                  AND (e.status = 'RUNNING' OR j.status = 'RUNNING' OR j.active_execution_id = :executionId)
            ) OR EXISTS (
                SELECT 1 FROM jobs j
                WHERE j.id = :jobId
                  AND (j.status = 'RUNNING' OR j.active_execution_id = :executionId)
            )
            """, nativeQuery = true)
    boolean isExecutionActiveForArtifactStorage(@Param("jobId") UUID jobId,
                                                 @Param("executionId") UUID executionId);

    @Query(value = """
            SELECT EXISTS (
                SELECT 1 FROM jobs j
                WHERE j.id = :jobId
                  AND (j.status IN ('PENDING', 'QUEUED', 'RUNNING', 'RETRY_SCHEDULED')
                       OR j.active_execution_id IS NOT NULL)
            ) OR EXISTS (
                SELECT 1 FROM job_executions e
                WHERE e.job_id = :jobId
                  AND e.status = 'RUNNING'
            )
            """, nativeQuery = true)
    boolean isJobActiveForArtifactStorage(@Param("jobId") UUID jobId);
}
