package com.runweave.job;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface JobLogRepository extends JpaRepository<JobLog, Long> {

    List<JobLog> findByExecutionIdAndIdGreaterThanOrderByIdAsc(UUID executionId, Long afterId, Pageable pageable);

    @Modifying
    @Query("DELETE FROM JobLog l WHERE l.loggedAt < :cutoff")
    int deleteLogsBefore(@Param("cutoff") Instant cutoff);

    @Modifying
    @Query(value = """
            DELETE FROM job_logs
            WHERE id IN (
                SELECT jl.id
                FROM job_logs jl
                JOIN job_executions je ON jl.execution_id = je.id
                WHERE jl.logged_at < :cutoff
                  AND je.status <> 'RUNNING'
                ORDER BY jl.logged_at ASC, jl.id ASC
                LIMIT :batchSize
            )
            """, nativeQuery = true)
    int deleteLogsBatchBeforeExcludingRunning(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);
}
