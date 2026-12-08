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
}
