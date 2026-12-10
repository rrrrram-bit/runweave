package com.runweave.dlq;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface DeadLetterJobRepository extends JpaRepository<DeadLetterJob, UUID> {
    Optional<DeadLetterJob> findByJobIdAndReprocessedAtIsNull(UUID jobId);
    List<DeadLetterJob> findByJobIdOrderByFailedAtDesc(UUID jobId);
    long countByReprocessedAtIsNull();
}
