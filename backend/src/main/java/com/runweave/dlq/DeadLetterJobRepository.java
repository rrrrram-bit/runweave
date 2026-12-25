package com.runweave.dlq;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface DeadLetterJobRepository extends JpaRepository<DeadLetterJob, UUID> {
    Optional<DeadLetterJob> findByJobIdAndReprocessedAtIsNull(UUID jobId);

    List<DeadLetterJob> findByJobIdOrderByFailedAtDesc(UUID jobId);

    long countByReprocessedAtIsNull();

    Page<DeadLetterJob> findByReprocessedAtIsNullOrderByFailedAtDescIdAsc(Pageable pageable);

    Page<DeadLetterJob> findAllByOrderByFailedAtDescIdAsc(Pageable pageable);

    @Query(value = "SELECT * FROM dead_letter_jobs WHERE id = :dlqId FOR UPDATE", nativeQuery = true)
    Optional<DeadLetterJob> lockByIdForUpdate(@Param("dlqId") UUID dlqId);

    @Query(value = """
        UPDATE dead_letter_jobs
        SET reprocessed_at = clock_timestamp(),
            reprocessed_by = :adminId
        WHERE id = :dlqId
          AND reprocessed_at IS NULL
        RETURNING reprocessed_at
        """, nativeQuery = true)
    Optional<Instant> markReprocessed(@Param("dlqId") UUID dlqId, @Param("adminId") UUID adminId);

    @Modifying
    @Query(value = "DELETE FROM dead_letter_jobs WHERE job_id IN (:jobIds)", nativeQuery = true)
    int deleteByJobIdInNative(@Param("jobIds") List<UUID> jobIds);
}
