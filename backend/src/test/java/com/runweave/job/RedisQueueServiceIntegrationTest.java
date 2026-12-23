package com.runweave.job;

import com.runweave.common.domain.JobPriority;
import com.runweave.common.redis.RedisKeys;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@Testcontainers
class RedisQueueServiceIntegrationTest {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redisTemplate;
    private static RedisQueueService redisQueueService;

    @BeforeAll
    static void initRedisClient() {
        RedisStandaloneConfiguration config =
                new RedisStandaloneConfiguration(redis.getHost(), redis.getMappedPort(6379));
        connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();

        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();

        redisQueueService = new RedisQueueService(redisTemplate);
    }

    @AfterAll
    static void destroyRedisClient() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    @BeforeEach
    void flushRedis() {
        redisTemplate.execute((RedisCallback<Void>) connection -> {
            connection.serverCommands().flushDb();
            return null;
        });
    }

    @Test
    void concurrentDuplicateEnqueueSucceedsOnceAndDeduplicatesInQueueAndSet() throws Exception {
        UUID jobId = UUID.randomUUID();
        int threads = 16;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Boolean> results = Collections.synchronizedList(new ArrayList<>(threads));
        List<Future<?>> futures = new ArrayList<>(threads);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                    results.add(redisQueueService.atomicEnqueueReady(jobId, JobPriority.HIGH));
                    return null;
                }));
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertThat(results).hasSize(threads);
        assertThat(results.stream().filter(Boolean::booleanValue).count()).isEqualTo(1);

        List<String> highQueue = redisTemplate.opsForList()
                .range(RedisKeys.readyQueue(JobPriority.HIGH), 0, -1);
        assertThat(highQueue).containsExactly(jobId.toString());
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, jobId.toString())).isTrue();
        assertThat(redisTemplate.opsForSet().size(RedisKeys.QUEUED_SET)).isEqualTo(1L);
    }

    @Test
    void concurrentDequeuePopsEveryEnqueuedUuidExactlyOnceAndClearsQueuesAndSet() throws Exception {
        int totalJobs = 40;
        Set<UUID> expectedIds = new HashSet<>(totalJobs);
        List<JobPriority> priorities = List.of(
                JobPriority.CRITICAL, JobPriority.HIGH, JobPriority.NORMAL, JobPriority.LOW);

        for (int i = 0; i < totalJobs; i++) {
            UUID jobId = UUID.randomUUID();
            expectedIds.add(jobId);
            assertThat(redisQueueService.atomicEnqueueReady(jobId, priorities.get(i % priorities.size())))
                    .isTrue();
        }

        int consumers = 8;
        CountDownLatch ready = new CountDownLatch(consumers);
        CountDownLatch start = new CountDownLatch(1);
        ConcurrentLinkedQueue<UUID> poppedIds = new ConcurrentLinkedQueue<>();
        List<Future<?>> futures = new ArrayList<>(consumers);

        ExecutorService pool = Executors.newFixedThreadPool(consumers);
        try {
            for (int i = 0; i < consumers; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                    while (true) {
                        Optional<UUID> popped = redisQueueService.atomicPopReady();
                        if (popped.isEmpty()) {
                            break;
                        }
                        poppedIds.add(popped.get());
                    }
                    return null;
                }));
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertThat(poppedIds).hasSize(totalJobs);
        Set<UUID> uniquePopped = new HashSet<>(poppedIds);
        assertThat(uniquePopped).containsExactlyInAnyOrderElementsOf(expectedIds);

        for (JobPriority priority : JobPriority.values()) {
            assertThat(redisTemplate.opsForList().size(RedisKeys.readyQueue(priority))).isZero();
        }
        assertThat(redisTemplate.opsForSet().size(RedisKeys.QUEUED_SET)).isZero();
        for (UUID id : expectedIds) {
            assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, id.toString())).isFalse();
        }
    }

    @Test
    void reEnqueueAfterDequeueSucceedsAndStoresSingleEntry() {
        UUID jobId = UUID.randomUUID();

        assertThat(redisQueueService.atomicEnqueueReady(jobId, JobPriority.NORMAL)).isTrue();

        Optional<UUID> popped = redisQueueService.atomicPopReady();
        assertThat(popped).contains(jobId);
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, jobId.toString())).isFalse();

        assertThat(redisQueueService.atomicEnqueueReady(jobId, JobPriority.NORMAL)).isTrue();

        List<String> normalQueue = redisTemplate.opsForList()
                .range(RedisKeys.readyQueue(JobPriority.NORMAL), 0, -1);
        assertThat(normalQueue).containsExactly(jobId.toString());
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, jobId.toString())).isTrue();
    }

    @Test
    void secondEnqueueAtDifferentPriorityIsRejectedWhileOriginalMembershipExists() {
        UUID jobId = UUID.randomUUID();

        assertThat(redisQueueService.atomicEnqueueReady(jobId, JobPriority.NORMAL)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(jobId, JobPriority.CRITICAL)).isFalse();

        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.NORMAL), 0, -1))
                .containsExactly(jobId.toString());
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.CRITICAL), 0, -1))
                .isEmpty();
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, jobId.toString())).isTrue();
    }

    @Test
    void atomicPopReadyReturnsJobsInPriorityOrder() {
        UUID lowId = UUID.randomUUID();
        UUID normalId = UUID.randomUUID();
        UUID highId = UUID.randomUUID();
        UUID criticalId = UUID.randomUUID();

        assertThat(redisQueueService.atomicEnqueueReady(lowId, JobPriority.LOW)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(normalId, JobPriority.NORMAL)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(highId, JobPriority.HIGH)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(criticalId, JobPriority.CRITICAL)).isTrue();

        // Bypass the 10% anti-starvation branch deterministically so strict priority order is exercised.
        ThreadLocalRandom deterministicRandom = mock(ThreadLocalRandom.class);
        when(deterministicRandom.nextInt(10)).thenReturn(1);

        List<UUID> poppedOrder = new ArrayList<>(4);
        try (MockedStatic<ThreadLocalRandom> threadLocalRandomMock = mockStatic(ThreadLocalRandom.class)) {
            threadLocalRandomMock.when(ThreadLocalRandom::current).thenReturn(deterministicRandom);
            for (int i = 0; i < 4; i++) {
                Optional<UUID> popped = redisQueueService.atomicPopReady();
                assertThat(popped).isPresent();
                poppedOrder.add(popped.get());
            }
        }

        assertThat(poppedOrder).containsExactly(criticalId, highId, normalId, lowId);
        assertThat(new HashSet<>(poppedOrder)).containsExactlyInAnyOrder(criticalId, highId, normalId, lowId);

        for (JobPriority priority : JobPriority.values()) {
            assertThat(redisTemplate.opsForList().size(RedisKeys.readyQueue(priority))).isZero();
        }
        assertThat(redisTemplate.opsForSet().size(RedisKeys.QUEUED_SET)).isZero();
        assertThat(redisQueueService.atomicPopReady()).isEmpty();
    }

    @Test
    void removeQueuedAndDelayedCleanlyPurgesStaleAndMalformedEntriesWithoutLosingLiveJobs() {
        UUID staleId = UUID.randomUUID();
        UUID keepId = UUID.randomUUID();

        assertThat(redisQueueService.atomicEnqueueReady(staleId, JobPriority.HIGH)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(keepId, JobPriority.HIGH)).isTrue();
        redisQueueService.addDelayed(staleId, System.currentTimeMillis() + 60_000L);
        redisQueueService.addDelayed(keepId, System.currentTimeMillis() + 60_000L);

        // Corrupt entry in ready queue / set
        redisTemplate.opsForSet().add(RedisKeys.QUEUED_SET, "not-a-uuid");
        redisTemplate.opsForList().rightPush(RedisKeys.readyQueue(JobPriority.LOW), "not-a-uuid");

        var sampled = redisQueueService.sampleQueuedIds(10);
        assertThat(sampled).containsExactlyInAnyOrder(staleId, keepId);
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, "not-a-uuid")).isFalse();
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.LOW), 0, -1)).isEmpty();

        assertThat(redisQueueService.removeQueued(staleId)).isTrue();
        assertThat(redisQueueService.removeDelayed(staleId)).isTrue();
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, staleId.toString())).isFalse();
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.HIGH), 0, -1))
                .containsExactly(keepId.toString());
        assertThat(redisTemplate.opsForZSet().score(RedisKeys.DELAYED_QUEUE, staleId.toString())).isNull();
        assertThat(redisTemplate.opsForZSet().score(RedisKeys.DELAYED_QUEUE, keepId.toString())).isNotNull();

        // Re-enqueue works once stale membership was removed
        assertThat(redisQueueService.atomicEnqueueReady(staleId, JobPriority.CRITICAL)).isTrue();
    }
}
