package com.runweave.job;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface JobScheduleRepository extends JpaRepository<JobSchedule, UUID> {

    Page<JobSchedule> findByCreatedByOrderByCreatedAtDesc(UUID createdBy, Pageable pageable);

    long countByCreatedByAndActiveTrue(UUID createdBy);

    @Query(value = """
            SELECT * FROM job_schedules
            WHERE is_active = TRUE AND next_run_at <= :now
            ORDER BY next_run_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT 50
            """, nativeQuery = true)
    List<JobSchedule> findDueSchedulesForUpdate(Instant now);
}
