package com.runweave.job;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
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
}
