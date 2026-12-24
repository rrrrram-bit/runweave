package com.runweave.job;

import com.runweave.common.redis.RedisKeys;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Maintains best-effort Redis lease-expiration mirror entries under {@link RedisKeys#LEASES}
 * to hint {@link com.runweave.scheduler.LeaseReaperService} alongside PostgreSQL reaper scans.
 */
@Service
public class RedisQueueService {

    private final StringRedisTemplate redisTemplate;

    public RedisQueueService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
    }

    public void registerLease(UUID jobId, UUID executionId, long leaseExpiresAtEpochMs) {
        redisTemplate.opsForZSet().add(RedisKeys.LEASES, jobId + ":" + executionId, leaseExpiresAtEpochMs);
    }

    public void removeLease(UUID jobId, UUID executionId) {
        redisTemplate.opsForZSet().remove(RedisKeys.LEASES, jobId + ":" + executionId);
    }

    public List<String> findExpiredLeases(long nowEpochMs, int limit) {
        var results = redisTemplate.opsForZSet()
                .rangeByScore(RedisKeys.LEASES, Double.NEGATIVE_INFINITY, nowEpochMs, 0, limit);
        if (results == null || results.isEmpty()) {
            return List.of();
        }
        return List.copyOf(results);
    }
}
