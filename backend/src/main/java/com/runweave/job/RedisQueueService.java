package com.runweave.job;

import com.runweave.common.domain.JobPriority;
import com.runweave.common.redis.RedisKeys;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class RedisQueueService {

    private static final DefaultRedisScript<Long> ENQUEUE_SCRIPT = new DefaultRedisScript<>("""
            if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
                return 0
            end
            redis.call('SADD', KEYS[1], ARGV[1])
            redis.call('RPUSH', KEYS[2], ARGV[1])
            return 1
            """, Long.class);

    private static final DefaultRedisScript<String> POP_READY_SCRIPT = new DefaultRedisScript<>("""
            for i = 1, 4 do
                local jobId = redis.call('LPOP', KEYS[i])
                if jobId then
                    redis.call('SREM', KEYS[5], jobId)
                    return jobId
                end
            end
            return nil
            """, String.class);

    private static final DefaultRedisScript<Long> REMOVE_QUEUED_SCRIPT = new DefaultRedisScript<>("""
            local removed = redis.call('SREM', KEYS[1], ARGV[1])
            for i = 2, 5 do
                local listRemoved = redis.call('LREM', KEYS[i], 0, ARGV[1])
                if listRemoved > 0 then
                    removed = 1
                end
            end
            return removed
            """, Long.class);

    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> POP_DUE_DELAYED_SCRIPT = new DefaultRedisScript<>("""
            local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
            if #items > 0 then
                redis.call('ZREM', KEYS[1], unpack(items))
            end
            return items
            """, List.class);

    private final StringRedisTemplate redisTemplate;
    private final EnumMap<JobPriority, AtomicInteger> queuedSampleCursors = new EnumMap<>(JobPriority.class);
    private final AtomicInteger delayedSampleCursor = new AtomicInteger(0);

    public RedisQueueService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        for (JobPriority priority : JobPriority.values()) {
            queuedSampleCursors.put(priority, new AtomicInteger(0));
        }
    }

    public boolean atomicEnqueueReady(UUID jobId, JobPriority priority) {
        Long result = redisTemplate.execute(
                ENQUEUE_SCRIPT,
                List.of(RedisKeys.QUEUED_SET, RedisKeys.readyQueue(priority)),
                jobId.toString()
        );
        return result != null && result == 1L;
    }

    public Optional<UUID> atomicPopReady() {
        List<String> keys;
        if (ThreadLocalRandom.current().nextInt(10) == 0) {
            // 10% anti-starvation check: inspect NORMAL/LOW before CRITICAL/HIGH
            keys = List.of(
                    RedisKeys.readyQueue(JobPriority.NORMAL),
                    RedisKeys.readyQueue(JobPriority.LOW),
                    RedisKeys.readyQueue(JobPriority.CRITICAL),
                    RedisKeys.readyQueue(JobPriority.HIGH),
                    RedisKeys.QUEUED_SET
            );
        } else {
            keys = List.of(
                    RedisKeys.readyQueue(JobPriority.CRITICAL),
                    RedisKeys.readyQueue(JobPriority.HIGH),
                    RedisKeys.readyQueue(JobPriority.NORMAL),
                    RedisKeys.readyQueue(JobPriority.LOW),
                    RedisKeys.QUEUED_SET
            );
        }
        String popped = redisTemplate.execute(POP_READY_SCRIPT, keys);
        if (popped == null || popped.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(UUID.fromString(popped));
    }

    public boolean removeQueued(UUID jobId) {
        if (jobId == null) {
            return false;
        }
        return removeQueuedRaw(jobId.toString());
    }

    private boolean removeQueuedRaw(String rawMember) {
        Long removed = redisTemplate.execute(
                REMOVE_QUEUED_SCRIPT,
                List.of(
                        RedisKeys.QUEUED_SET,
                        RedisKeys.readyQueue(JobPriority.CRITICAL),
                        RedisKeys.readyQueue(JobPriority.HIGH),
                        RedisKeys.readyQueue(JobPriority.NORMAL),
                        RedisKeys.readyQueue(JobPriority.LOW)
                ),
                rawMember
        );
        return removed != null && removed > 0L;
    }

    public boolean removeDelayed(UUID jobId) {
        if (jobId == null) {
            return false;
        }
        Long removed = redisTemplate.opsForZSet().remove(RedisKeys.DELAYED_QUEUE, jobId.toString());
        return removed != null && removed > 0L;
    }

    public Set<UUID> sampleQueuedIds(int limit) {
        if (limit < 1) {
            return Set.of();
        }
        Set<UUID> candidates = new LinkedHashSet<>();
        JobPriority[] priorities = JobPriority.values();
        int buckets = priorities.length + 1;
        int perBucketLimit = Math.max(1, (limit + buckets - 1) / buckets);

        for (JobPriority priority : priorities) {
            String key = RedisKeys.readyQueue(priority);
            Long listSize = redisTemplate.opsForList().size(key);
            if (listSize == null || listSize <= 0L) {
                queuedSampleCursors.get(priority).set(0);
                continue;
            }
            int total = (int) Math.min(Integer.MAX_VALUE, listSize);
            int window = Math.min(perBucketLimit, total);
            int start = Math.floorMod(queuedSampleCursors.get(priority).getAndAdd(window), total);
            int end = Math.min(total - 1, start + window - 1);
            List<String> slice = redisTemplate.opsForList().range(key, start, end);
            if (slice != null) {
                for (String raw : slice) {
                    collectOrPurgeMalformedQueued(raw, candidates);
                    if (candidates.size() >= limit) {
                        return candidates;
                    }
                }
            }
        }

        int remaining = limit - candidates.size();
        if (remaining > 0) {
            Set<String> setSample = redisTemplate.opsForSet().distinctRandomMembers(RedisKeys.QUEUED_SET, remaining);
            if (setSample != null) {
                for (String raw : setSample) {
                    collectOrPurgeMalformedQueued(raw, candidates);
                    if (candidates.size() >= limit) {
                        return candidates;
                    }
                }
            }
        }
        return candidates;
    }

    public Set<UUID> sampleDelayedIds(int limit) {
        if (limit < 1) {
            return Set.of();
        }
        Long zSize = redisTemplate.opsForZSet().zCard(RedisKeys.DELAYED_QUEUE);
        if (zSize == null || zSize <= 0L) {
            delayedSampleCursor.set(0);
            return Set.of();
        }
        int total = (int) Math.min(Integer.MAX_VALUE, zSize);
        int window = Math.min(limit, total);
        int start = Math.floorMod(delayedSampleCursor.getAndAdd(window), total);
        int end = Math.min(total - 1, start + window - 1);
        Set<String> rawMembers = redisTemplate.opsForZSet().range(RedisKeys.DELAYED_QUEUE, start, end);
        if (rawMembers == null || rawMembers.isEmpty()) {
            return Set.of();
        }
        Set<UUID> candidates = new LinkedHashSet<>(rawMembers.size());
        for (String raw : rawMembers) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            try {
                candidates.add(UUID.fromString(raw.trim()));
            } catch (IllegalArgumentException ex) {
                redisTemplate.opsForZSet().remove(RedisKeys.DELAYED_QUEUE, raw);
            }
        }
        return candidates;
    }

    private void collectOrPurgeMalformedQueued(String raw, Set<UUID> candidates) {
        if (raw == null || raw.isBlank()) {
            return;
        }
        try {
            candidates.add(UUID.fromString(raw.trim()));
        } catch (IllegalArgumentException ex) {
            removeQueuedRaw(raw);
        }
    }

    public void addDelayed(UUID jobId, long executeAtEpochMs) {
        redisTemplate.opsForZSet().add(RedisKeys.DELAYED_QUEUE, jobId.toString(), executeAtEpochMs);
    }

    @SuppressWarnings("unchecked")
    public List<UUID> popDueDelayed(long nowEpochMs, int batchSize) {
        List<String> items = redisTemplate.execute(
                POP_DUE_DELAYED_SCRIPT,
                List.of(RedisKeys.DELAYED_QUEUE),
                String.valueOf(nowEpochMs),
                String.valueOf(batchSize)
        );
        if (items == null || items.isEmpty()) {
            return List.of();
        }
        return items.stream().map(UUID::fromString).toList();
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

    public Map<String, Long> getQueueDepths() {
        Map<String, Long> depths = new LinkedHashMap<>();
        for (JobPriority p : JobPriority.values()) {
            Long size = redisTemplate.opsForList().size(RedisKeys.readyQueue(p));
            depths.put(p.name(), size != null ? size : 0L);
        }
        Long delayed = redisTemplate.opsForZSet().zCard(RedisKeys.DELAYED_QUEUE);
        depths.put("DELAYED", delayed != null ? delayed : 0L);
        return depths;
    }
}
