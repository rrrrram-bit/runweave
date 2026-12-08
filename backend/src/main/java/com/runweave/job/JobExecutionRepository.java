package com.runweave.job;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface JobExecutionRepository extends JpaRepository<JobExecution, UUID> {
    List<JobExecution> findByJobIdOrderByAttemptNumberDesc(UUID jobId);

    @Query("SELECT COALESCE(MAX(e.attemptNumber), 0) + 1 FROM JobExecution e WHERE e.jobId = :jobId")
    int findNextAttemptNumber(@Param("jobId") UUID jobId);
}
