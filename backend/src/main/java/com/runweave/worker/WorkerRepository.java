package com.runweave.worker;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;

public interface WorkerRepository extends JpaRepository<Worker, String> {

    Page<Worker> findAllByOrderByLastHeartbeatAtDescIdAsc(Pageable pageable);

    @Query(value = "SELECT clock_timestamp()", nativeQuery = true)
    Instant currentDatabaseTimestamp();

    @Query("""
            SELECT w.status,
                   COUNT(w),
                   COALESCE(SUM(w.maxConcurrency), 0),
                   COALESCE(SUM(w.activeJobs), 0),
                   COALESCE(SUM(CASE WHEN w.maxConcurrency > w.activeJobs THEN w.maxConcurrency - w.activeJobs ELSE 0 END), 0)
            FROM Worker w
            GROUP BY w.status
            """)
    java.util.List<Object[]> summarizeFleetByStatus();

    @Query(value = "SELECT * FROM workers WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Worker> lockById(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET status = 'DRAINING'
            WHERE id = :id AND status = 'ACTIVE'
            """, nativeQuery = true)
    int markDraining(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET status = 'OFFLINE'
            WHERE id = :id
            """, nativeQuery = true)
    int markOffline(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET last_heartbeat_at = clock_timestamp()
            WHERE id = :id AND status IN ('ACTIVE', 'DRAINING')
            """, nativeQuery = true)
    int updateHeartbeat(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET active_jobs = active_jobs + 1
            WHERE id = :id
            """, nativeQuery = true)
    int incrementActiveJobs(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET active_jobs = active_jobs + 1
            WHERE id = :id
              AND status = 'ACTIVE'
              AND active_jobs < max_concurrency
            """, nativeQuery = true)
    int reserveCapacity(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET active_jobs = active_jobs - 1
            WHERE id = :id
              AND active_jobs > 0
            """, nativeQuery = true)
    int releaseCapacity(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET active_jobs = GREATEST(0, active_jobs - 1)
            WHERE id = :id
            """, nativeQuery = true)
    int decrementActiveJobs(@Param("id") String id);

    @Modifying
    @Query(value = """
            UPDATE workers
            SET status = 'OFFLINE'
            WHERE status IN ('ACTIVE', 'DRAINING')
              AND last_heartbeat_at <= :cutoff
            """, nativeQuery = true)
    int markStaleWorkersOffline(@Param("cutoff") Instant cutoff);

    @Modifying
    @Query(value = """
            UPDATE workers w
            SET active_jobs = 0
            WHERE w.status = 'OFFLINE'
              AND w.active_jobs > 0
              AND NOT EXISTS (
                  SELECT 1 FROM job_executions je
                  WHERE je.worker_id = w.id AND je.status = 'RUNNING'
              )
            """, nativeQuery = true)
    int resetOrphanedActiveJobs();
}

