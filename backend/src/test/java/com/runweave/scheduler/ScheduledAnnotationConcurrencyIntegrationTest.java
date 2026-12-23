package com.runweave.scheduler;

import com.runweave.common.redis.RedisKeys;
import com.runweave.worker.WorkerRegistrationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.worker.heartbeat-interval-ms=25",
        "runweave.worker.heartbeat-initial-delay-ms=0",
        "runweave.worker.poll-initial-delay-ms=600000",
        "runweave.scheduler.initial-delay-ms=600000"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class ScheduledAnnotationConcurrencyIntegrationTest {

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
    }

    static final class SlowScheduledBlocker {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger activeRuns = new AtomicInteger(0);
        final AtomicInteger maxConcurrentRuns = new AtomicInteger(0);
        final AtomicReference<String> threadName = new AtomicReference<>();

        @Scheduled(fixedDelay = 25, initialDelay = 0)
        public void slowScheduledOperation() {
            int inFlight = activeRuns.incrementAndGet();
            maxConcurrentRuns.accumulateAndGet(inFlight, Math::max);
            try {
                threadName.compareAndSet(null, Thread.currentThread().getName());
                entered.countDown();
                release.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                activeRuns.decrementAndGet();
            }
        }
    }

    @TestConfiguration
    static class BlockerConfig {
        @Bean
        SlowScheduledBlocker slowScheduledBlocker() {
            return new SlowScheduledBlocker();
        }
    }

    @Autowired private SlowScheduledBlocker slowBlocker;
    @Autowired private WorkerRegistrationService registrationService;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    @Test
    void slowScheduledTaskNeverBlocksScheduledWorkerHeartbeatAnnotation() throws Exception {
        try {
            assertThat(slowBlocker.entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(slowBlocker.threadName.get()).startsWith("runweave-sched-");

            String workerId = registrationService.getWorkerId();
            Instant registeredHeartbeat = jdbcTemplate.queryForObject(
                    "SELECT last_heartbeat_at FROM workers WHERE id = ?",
                    Instant.class,
                    workerId);
            assertThat(registeredHeartbeat).isNotNull();

            // Wait via bounded condition polling for the real @Scheduled sendHeartbeat() to advance DB heartbeat
            // while slowScheduledOperation() remains blocked on release latch.
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            Instant observedHeartbeat = registeredHeartbeat;
            while (System.nanoTime() < deadlineNanos) {
                Instant latest = jdbcTemplate.queryForObject(
                        "SELECT last_heartbeat_at FROM workers WHERE id = ?",
                        Instant.class,
                        workerId);
                if (latest != null && latest.isAfter(registeredHeartbeat)) {
                    observedHeartbeat = latest;
                    break;
                }
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(25));
            }

            assertThat(observedHeartbeat).isAfter(registeredHeartbeat);
            assertThat(redisTemplate.opsForValue().get(RedisKeys.workerHeartbeat(workerId)))
                    .contains("\"status\":\"ACTIVE\"");
            assertThat(slowBlocker.maxConcurrentRuns.get()).isEqualTo(1);
        } finally {
            slowBlocker.release.countDown();
        }
    }
}
