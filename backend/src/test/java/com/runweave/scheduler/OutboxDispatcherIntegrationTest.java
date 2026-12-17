package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.redis.RedisKeys;
import com.runweave.job.RedisQueueService;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.OutboxPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("scheduler")
class OutboxDispatcherIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        // Disable background auto-polling during deterministic test execution
        registry.add("runweave.scheduler.outbox-poll-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.reaper-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.initial-delay-ms", () -> 600_000);
    }

    @Autowired
    private OutboxDispatcher outboxDispatcher;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private RedisQueueService redisQueueService;

    @Autowired
    private RunWeaveProperties properties;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanState() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();
    }

    @Test
    void readyEventPublishedToCorrectPriorityQueueAndMarkedPublished() {
        UUID jobId = UUID.randomUUID();
        outboxPublisher.enqueueReady(jobId, JobPriority.HIGH, "JOB_ENQUEUE_READY");

        outboxDispatcher.dispatchPendingEvents();

        List<String> highQueue = redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.HIGH), 0, -1);
        assertThat(highQueue).containsExactly(jobId.toString());
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, jobId.toString())).isTrue();

        List<OutboxEvent> all = outboxEventRepository.findAll();
        assertThat(all).hasSize(1);
        OutboxEvent event = all.getFirst();
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(event.getClaimToken()).isNull();
        assertThat(event.getLockedBy()).isNull();
        assertThat(event.getPublishedAt()).isNotNull();
    }

    @Test
    void delayedEventAddedWithCorrectTimestampAndMarkedPublished() {
        UUID jobId = UUID.randomUUID();
        Instant executeAt = Instant.now().plusSeconds(120);
        outboxPublisher.enqueueDelayed(jobId, JobPriority.NORMAL, executeAt);

        outboxDispatcher.dispatchPendingEvents();

        Double score = redisTemplate.opsForZSet().score(RedisKeys.DELAYED_QUEUE, jobId.toString());
        assertThat(score).isNotNull();
        assertThat(score.longValue()).isEqualTo(executeAt.toEpochMilli());

        OutboxEvent event = outboxEventRepository.findAll().getFirst();
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
    }

    @Test
    void failedPublishingIncrementsRetryCountAndSchedulesRetry() {
        UUID jobId = UUID.randomUUID();
        outboxPublisher.enqueueReady(jobId, JobPriority.CRITICAL, "JOB_ENQUEUE_READY");

        RedisQueueService failingRedis = mock(RedisQueueService.class);
        doThrow(new RuntimeException("Redis connection refused"))
                .when(failingRedis).atomicEnqueueReady(any(), any());

        OutboxDispatcher failingDispatcher = new OutboxDispatcher(
                outboxEventRepository, failingRedis, properties, "failing-dispatcher-1");
        failingDispatcher.dispatchPendingEvents();

        OutboxEvent event = outboxEventRepository.findAll().getFirst();
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getClaimToken()).isNull();
        assertThat(event.getLockedBy()).isNull();
        assertThat(event.getLastError()).contains("Redis connection refused");
        assertThat(event.getNextAttemptAt()).isAfter(event.getCreatedAt());
    }

    @Test
    void expiredProcessingClaimsAreRecovered() {
        UUID jobId = UUID.randomUUID();
        outboxPublisher.enqueueReady(jobId, JobPriority.LOW, "JOB_ENQUEUE_READY");

        List<OutboxEvent> claimed = outboxEventRepository.claimBatch("crashed-dispatcher", 30, 10);
        assertThat(claimed).hasSize(1);
        UUID eventId = claimed.getFirst().getId();

        jdbcTemplate.update(
                "UPDATE outbox_events SET locked_until = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                eventId
        );

        outboxDispatcher.recoverExpiredProcessingClaims();

        OutboxEvent recovered = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(recovered.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(recovered.getRetryCount()).isEqualTo(1);
        assertThat(recovered.getClaimToken()).isNull();
        assertThat(recovered.getLockedBy()).isNull();
        assertThat(recovered.getLockedUntil()).isNull();
    }

    @Test
    void invalidEventPayloadsAreHandledSafely() {
        OutboxEvent unknownType = new OutboxEvent();
        unknownType.setAggregateType("JOB");
        unknownType.setAggregateId(UUID.randomUUID());
        unknownType.setEventType("UNKNOWN_EVENT");
        unknownType.setPayload(Map.of("jobId", UUID.randomUUID().toString()));
        outboxEventRepository.save(unknownType);

        OutboxEvent badPriority = new OutboxEvent();
        badPriority.setAggregateType("JOB");
        badPriority.setAggregateId(UUID.randomUUID());
        badPriority.setEventType("JOB_ENQUEUE_READY");
        badPriority.setPayload(Map.of("jobId", UUID.randomUUID().toString(), "priority", "INVALID_TIER"));
        outboxEventRepository.save(badPriority);

        outboxDispatcher.dispatchPendingEvents();

        List<OutboxEvent> events = outboxEventRepository.findAll();
        assertThat(events).hasSize(2);
        assertThat(events).allSatisfy(ev -> {
            assertThat(ev.getStatus()).isEqualTo(OutboxStatus.PENDING);
            assertThat(ev.getRetryCount()).isEqualTo(1);
            assertThat(ev.getLastError()).isNotBlank();
            assertThat(ev.getClaimToken()).isNull();
        });
    }

    @Test
    void concurrentDispatchersCannotClaimSameEventConcurrently() throws Exception {
        int totalEvents = 15;
        for (int i = 0; i < totalEvents; i++) {
            outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.NORMAL, "JOB_ENQUEUE_READY");
        }

        List<UUID> claimedByD1 = Collections.synchronizedList(new ArrayList<>());
        List<UUID> claimedByD2 = Collections.synchronizedList(new ArrayList<>());

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch startGate = new CountDownLatch(1);

        Future<?> f1 = pool.submit(() -> {
            startGate.await();
            outboxEventRepository.claimBatch("dispatcher-1", 30, 10)
                    .forEach(e -> claimedByD1.add(e.getId()));
            return null;
        });
        Future<?> f2 = pool.submit(() -> {
            startGate.await();
            outboxEventRepository.claimBatch("dispatcher-2", 30, 10)
                    .forEach(e -> claimedByD2.add(e.getId()));
            return null;
        });

        startGate.countDown();
        f1.get(10, TimeUnit.SECONDS);
        f2.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        Set<UUID> intersection = new HashSet<>(claimedByD1);
        intersection.retainAll(claimedByD2);
        assertThat(intersection).isEmpty();
        assertThat(claimedByD1.size() + claimedByD2.size()).isEqualTo(totalEvents);
    }

    @Test
    void renewClaimSucceedsWhileActiveAndExtendsLockedUntil() {
        outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.HIGH, "JOB_ENQUEUE_READY");
        OutboxEvent claimed = outboxEventRepository.claimBatch("dispatcher-renew", 10, 10).getFirst();

        int renewed = outboxEventRepository.renewClaim(
                claimed.getId(), "dispatcher-renew", claimed.getClaimToken(), 120);
        assertThat(renewed).isEqualTo(1);

        OutboxEvent updated = outboxEventRepository.findById(claimed.getId()).orElseThrow();
        assertThat(updated.getLockedUntil()).isAfter(claimed.getLockedUntil());
    }

    @Test
    void renewClaimFailsAfterClaimExpiration() {
        outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.HIGH, "JOB_ENQUEUE_READY");
        OutboxEvent claimed = outboxEventRepository.claimBatch("dispatcher-expired", 30, 10).getFirst();

        jdbcTemplate.update(
                "UPDATE outbox_events SET locked_until = clock_timestamp() - INTERVAL '1 second' WHERE id = ?",
                claimed.getId()
        );

        int renewed = outboxEventRepository.renewClaim(
                claimed.getId(), "dispatcher-expired", claimed.getClaimToken(), 120);
        assertThat(renewed).isZero();
    }

    @Test
    void renewClaimFailsAfterClaimReassignment() {
        outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.HIGH, "JOB_ENQUEUE_READY");
        OutboxEvent claimed = outboxEventRepository.claimBatch("dispatcher-old", 30, 10).getFirst();

        // Simulate expiry + recovery + reassignment to another dispatcher
        jdbcTemplate.update(
                "UPDATE outbox_events SET locked_until = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                claimed.getId()
        );
        outboxEventRepository.recoverExpiredProcessing();
        OutboxEvent reassigned = outboxEventRepository.claimBatch("dispatcher-new", 30, 10).getFirst();
        assertThat(reassigned.getClaimToken()).isNotEqualTo(claimed.getClaimToken());

        int oldRenew = outboxEventRepository.renewClaim(
                claimed.getId(), "dispatcher-old", claimed.getClaimToken(), 120);
        assertThat(oldRenew).isZero();
    }

    @Test
    void staleDispatcherDoesNotPublishEvent() {
        outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.NORMAL, "JOB_ENQUEUE_READY");
        OutboxEvent staleClaim = outboxEventRepository.claimBatch("stale-dispatcher", 30, 10).getFirst();

        // Expire and reassign to a new dispatcher
        jdbcTemplate.update(
                "UPDATE outbox_events SET locked_until = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                staleClaim.getId()
        );
        outboxEventRepository.recoverExpiredProcessing();
        outboxEventRepository.claimBatch("active-dispatcher", 30, 10);

        RedisQueueService mockRedis = mock(RedisQueueService.class);
        OutboxDispatcher staleDispatcher = new OutboxDispatcher(
                outboxEventRepository, mockRedis, properties, "stale-dispatcher");

        staleDispatcher.processClaimedEvent(staleClaim);

        verifyNoInteractions(mockRedis);
    }

    @Test
    void redisPublicationIsIdempotentWhenClaimIsLostBeforeAcknowledgement() {
        UUID jobId = UUID.randomUUID();
        outboxPublisher.enqueueReady(jobId, JobPriority.HIGH, "JOB_ENQUEUE_READY");

        List<OutboxEvent> oldClaims = outboxEventRepository.claimBatch("dispatcher-old", 30, 10);
        assertThat(oldClaims).hasSize(1);
        OutboxEvent oldClaim = oldClaims.getFirst();

        AtomicBoolean firstInvocation = new AtomicBoolean(true);
        AtomicBoolean firstEnqueueResult = new AtomicBoolean(false);
        AtomicReference<OutboxEvent> newClaimRef = new AtomicReference<>();

        RedisQueueService claimStealingQueue = new RedisQueueService(redisTemplate) {
            @Override
            public boolean atomicEnqueueReady(UUID targetJobId, JobPriority targetPriority) {
                boolean enqueued = super.atomicEnqueueReady(targetJobId, targetPriority);
                if (firstInvocation.compareAndSet(true, false)) {
                    firstEnqueueResult.set(enqueued);
                    jdbcTemplate.update(
                            "UPDATE outbox_events SET locked_until = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                            oldClaim.getId()
                    );
                    int recovered = outboxEventRepository.recoverExpiredProcessing();
                    assertThat(recovered).isEqualTo(1);
                    List<OutboxEvent> reclaimed = outboxEventRepository.claimBatch("dispatcher-new", 30, 10);
                    assertThat(reclaimed).hasSize(1);
                    newClaimRef.set(reclaimed.getFirst());
                }
                return enqueued;
            }
        };

        OutboxDispatcher oldDispatcher = new OutboxDispatcher(
                outboxEventRepository, claimStealingQueue, properties, "dispatcher-old");
        oldDispatcher.processClaimedEvent(oldClaim);

        assertThat(firstEnqueueResult.get()).isTrue();
        OutboxEvent newClaim = newClaimRef.get();
        assertThat(newClaim).isNotNull();
        assertThat(newClaim.getClaimToken()).isNotEqualTo(oldClaim.getClaimToken());

        // Verify the old dispatcher did not acknowledge the event after losing ownership
        OutboxEvent afterOldDispatch = outboxEventRepository.findById(oldClaim.getId()).orElseThrow();
        assertThat(afterOldDispatch.getStatus()).isEqualTo(OutboxStatus.PROCESSING);
        assertThat(afterOldDispatch.getPublishedAt()).isNull();
        assertThat(afterOldDispatch.getLockedBy()).isEqualTo("dispatcher-new");
        assertThat(afterOldDispatch.getClaimToken()).isEqualTo(newClaim.getClaimToken());
        assertThat(afterOldDispatch.getRetryCount()).isEqualTo(1);

        OutboxDispatcher newDispatcher = new OutboxDispatcher(
                outboxEventRepository, redisQueueService, properties, "dispatcher-new");
        newDispatcher.processClaimedEvent(newClaim);

        List<String> highQueue = redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.HIGH), 0, -1);
        assertThat(highQueue).containsExactly(jobId.toString());
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, jobId.toString())).isTrue();

        OutboxEvent finalEvent = outboxEventRepository.findById(oldClaim.getId()).orElseThrow();
        assertThat(finalEvent.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(finalEvent.getPublishedAt()).isNotNull();
        assertThat(finalEvent.getClaimToken()).isNull();
        assertThat(finalEvent.getLockedBy()).isNull();
        assertThat(finalEvent.getLockedUntil()).isNull();
        assertThat(finalEvent.getRetryCount()).isEqualTo(1);
    }
}
