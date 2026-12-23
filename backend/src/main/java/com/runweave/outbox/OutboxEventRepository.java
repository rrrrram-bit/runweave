package com.runweave.outbox;

import com.runweave.common.domain.OutboxStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    Page<OutboxEvent> findByStatusOrderByCreatedAtDesc(OutboxStatus status, Pageable pageable);

    Page<OutboxEvent> findByStatusOrderByCreatedAtDescIdAsc(OutboxStatus status, Pageable pageable);

    Page<OutboxEvent> findAllByOrderByCreatedAtDescIdAsc(Pageable pageable);

    long countByStatus(OutboxStatus status);

    @Query("SELECT o.status, COUNT(o) FROM OutboxEvent o GROUP BY o.status")
    List<Object[]> countByStatusGrouped();

    @Query(value = """
            SELECT COALESCE((
                SELECT GREATEST(
                    0,
                    FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - created_at)))::BIGINT
                )
                FROM outbox_events
                WHERE status = 'PENDING'
                ORDER BY created_at ASC
                LIMIT 1
            ), 0)
            """, nativeQuery = true)
    long findOldestPendingAgeSeconds();

    @Transactional
    @Query(value = """
            WITH claimed AS (
                SELECT id FROM outbox_events
                WHERE status = 'PENDING' AND next_attempt_at <= clock_timestamp()
                ORDER BY created_at ASC
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox_events
            SET status = 'PROCESSING',
                claim_token = gen_random_uuid(),
                locked_by = :dispatcherId,
                locked_until = clock_timestamp() + (:lockSeconds * INTERVAL '1 second')
            WHERE id IN (SELECT id FROM claimed)
            RETURNING *
            """, nativeQuery = true)
    List<OutboxEvent> claimBatch(@Param("dispatcherId") String dispatcherId,
                                 @Param("lockSeconds") int lockSeconds,
                                 @Param("batchSize") int batchSize);

    @Transactional
    @Modifying
    @Query(value = """
            UPDATE outbox_events
            SET locked_until = clock_timestamp() + (:lockSeconds * INTERVAL '1 second')
            WHERE id = :id
              AND status = 'PROCESSING'
              AND locked_by = :dispatcherId
              AND claim_token = :claimToken
              AND locked_until > clock_timestamp()
            """, nativeQuery = true)
    int renewClaim(@Param("id") UUID id,
                   @Param("dispatcherId") String dispatcherId,
                   @Param("claimToken") UUID claimToken,
                   @Param("lockSeconds") int lockSeconds);

    @Transactional
    @Modifying
    @Query(value = """
            UPDATE outbox_events
            SET status = 'PUBLISHED',
                published_at = clock_timestamp(),
                claim_token = NULL,
                locked_by = NULL,
                locked_until = NULL
            WHERE id = :id
              AND status = 'PROCESSING'
              AND locked_by = :dispatcherId
              AND claim_token = :claimToken
            """, nativeQuery = true)
    int markPublished(@Param("id") UUID id,
                      @Param("dispatcherId") String dispatcherId,
                      @Param("claimToken") UUID claimToken);

    @Transactional
    @Modifying
    @Query(value = """
            UPDATE outbox_events
            SET status = CASE WHEN retry_count + 1 >= max_retries THEN 'FAILED' ELSE 'PENDING' END,
                retry_count = retry_count + 1,
                next_attempt_at = clock_timestamp() + (:backoffMs * INTERVAL '1 millisecond'),
                last_error = :error,
                claim_token = NULL,
                locked_by = NULL,
                locked_until = NULL
            WHERE id = :id
              AND status = 'PROCESSING'
              AND locked_by = :dispatcherId
              AND claim_token = :claimToken
            """, nativeQuery = true)
    int markFailedAttempt(@Param("id") UUID id,
                          @Param("dispatcherId") String dispatcherId,
                          @Param("claimToken") UUID claimToken,
                          @Param("backoffMs") long backoffMs,
                          @Param("error") String error);

    @Transactional
    @Modifying
    @Query(value = """
            UPDATE outbox_events
            SET status = CASE WHEN retry_count + 1 >= max_retries THEN 'FAILED' ELSE 'PENDING' END,
                retry_count = retry_count + 1,
                last_error = 'Processing lock expired',
                claim_token = NULL,
                locked_by = NULL,
                locked_until = NULL
            WHERE status = 'PROCESSING' AND locked_until <= clock_timestamp()
            """, nativeQuery = true)
    int recoverExpiredProcessing();

    @Transactional
    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.status = 'PUBLISHED' AND e.publishedAt < :cutoff")
    int deletePublishedBefore(@Param("cutoff") Instant cutoff);

    @Modifying
    @Query(value = """
            DELETE FROM outbox_events
            WHERE id IN (
                SELECT id
                FROM outbox_events
                WHERE status = 'PUBLISHED'
                  AND published_at IS NOT NULL
                  AND published_at < :cutoff
                ORDER BY published_at ASC, id ASC
                LIMIT :batchSize
            )
            """, nativeQuery = true)
    int deletePublishedBatchBefore(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);

    @Query(value = "SELECT * FROM outbox_events WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<OutboxEvent> lockByIdForUpdate(@Param("id") UUID id);

    @Query(value = """
            UPDATE outbox_events
            SET status = 'PENDING',
                retry_count = 0,
                next_attempt_at = clock_timestamp(),
                claim_token = NULL,
                locked_by = NULL,
                locked_until = NULL
            WHERE id = :id
              AND status = 'FAILED'
              AND claim_token IS NULL
              AND locked_by IS NULL
              AND locked_until IS NULL
            RETURNING next_attempt_at
            """, nativeQuery = true)
    Optional<Instant> retryFailedEvent(@Param("id") UUID id);
}
