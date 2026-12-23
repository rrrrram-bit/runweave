package com.runweave.auth;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface RefreshTokenRepository extends JpaRepository<RefreshToken, UUID> {
    Optional<RefreshToken> findByTokenHash(String tokenHash);

    @Query(value = """
            UPDATE refresh_tokens
            SET revoked_at = clock_timestamp()
            WHERE token_hash = :tokenHash
              AND revoked_at IS NULL
              AND expires_at > clock_timestamp()
            RETURNING *
            """, nativeQuery = true)
    Optional<RefreshToken> consumeActiveToken(@Param("tokenHash") String tokenHash);

    @Modifying
    @Query(value = """
            UPDATE refresh_tokens
            SET revoked_at = clock_timestamp()
            WHERE family_id = :familyId
              AND user_id = :userId
              AND revoked_at IS NULL
            """, nativeQuery = true)
    int revokeActiveFamily(@Param("familyId") UUID familyId, @Param("userId") UUID userId);

    @Modifying
    @Query(value = """
            UPDATE refresh_tokens
            SET revoked_at = clock_timestamp()
            WHERE token_hash = :tokenHash
              AND revoked_at IS NULL
            """, nativeQuery = true)
    int revokeIfActive(@Param("tokenHash") String tokenHash);

    @Modifying
    @Query(value = """
            DELETE FROM refresh_tokens
            WHERE id IN (
                SELECT id
                FROM refresh_tokens
                WHERE expires_at < :cutoff
                ORDER BY expires_at ASC, id ASC
                LIMIT :batchSize
            )
            """, nativeQuery = true)
    int deleteExpiredBatchBefore(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);
}
