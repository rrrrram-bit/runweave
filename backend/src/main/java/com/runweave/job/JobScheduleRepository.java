package com.runweave.job;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface JobScheduleRepository extends JpaRepository<JobSchedule, UUID> {

    Page<JobSchedule> findByCreatedBy(UUID createdBy, Pageable pageable);

    Page<JobSchedule> findByCreatedByOrderByCreatedAtDesc(UUID createdBy, Pageable pageable);

    long countByCreatedByAndActiveTrue(UUID createdBy);

    long countByCreatedBy(UUID createdBy);

    long countByActiveTrue();

    @Query(value = """
            SELECT * FROM job_schedules
            WHERE is_active = TRUE AND next_run_at <= :now
            ORDER BY next_run_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<JobSchedule> findDueSchedulesForUpdate(@Param("now") Instant now,
                                                @Param("batchSize") int batchSize);

    @Modifying
    @Query(value = """
            DELETE FROM job_schedules
            WHERE id IN (
                SELECT s.id FROM job_schedules s
                JOIN users u ON u.id = s.created_by
                WHERE u.role = 'DEMO'
                  AND s.updated_at < :cutoff
                  AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.schedule_id = s.id)
                ORDER BY s.updated_at ASC, s.id ASC
                LIMIT :batchSize
            )
            """, nativeQuery = true)
    int deleteExpiredDemoSchedulesBatch(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);
}
