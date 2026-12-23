package com.runweave.scheduler;

import com.runweave.common.redis.RedisKeys;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRegistrationService;
import com.runweave.worker.WorkerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class SchedulingExecutorIntegrationTest {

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

    @Autowired private TaskScheduler taskScheduler;
    @Autowired private WorkerRegistrationService workerRegistrationService;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void resetState() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM jobs");
    }

    @Test
    void configuresThreadPoolTaskSchedulerIgnoringVirtualThreadSingleThreadFallback() {
        assertThat(taskScheduler).isInstanceOf(ThreadPoolTaskScheduler.class);
        ThreadPoolTaskScheduler poolScheduler = (ThreadPoolTaskScheduler) taskScheduler;
        assertThat(poolScheduler.getScheduledThreadPoolExecutor().getCorePoolSize()).isEqualTo(10);
        assertThat(poolScheduler.getScheduledThreadPoolExecutor().getRemoveOnCancelPolicy()).isTrue();
    }

    @Test
    void blockedSlowScheduledTasksDoNotStarveWorkerHeartbeatsOrMaintenanceTasks() throws Exception {
        workerRegistrationService.register();
        String workerId = workerRegistrationService.getWorkerId();
        Worker initialWorker = workerRepository.findById(workerId).orElseThrow();
        Instant initialHeartbeat = initialWorker.getLastHeartbeatAt();

        // Simulate 6 concurrent scheduled tasks blocked on slow Redis/DB/FS calls (> a 4-thread pool).
        int blockerCount = 6;
        CountDownLatch blockersEntered = new CountDownLatch(blockerCount);
        CountDownLatch releaseBlockers = new CountDownLatch(1);
        Set<String> blockerThreads = ConcurrentHashMap.newKeySet();

        ScheduledFuture<?>[] blockerFutures = new ScheduledFuture<?>[blockerCount];
        ScheduledFuture<?> heartbeatFuture = null;
        ScheduledFuture<?> leaseMaintenanceFuture = null;

        try {
            for (int i = 0; i < blockerCount; i++) {
                blockerFutures[i] = taskScheduler.scheduleWithFixedDelay(() -> {
                    blockerThreads.add(Thread.currentThread().getName());
                    blockersEntered.countDown();
                    try {
                        releaseBlockers.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, Duration.ofMillis(10));
            }

            assertThat(blockersEntered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(blockerThreads).hasSize(blockerCount);

            // While all 6 slow tasks remain blocked, heartbeat and lease-maintenance tasks execute freely.
            CountDownLatch heartbeatTicks = new CountDownLatch(2);
            CountDownLatch maintenanceTicks = new CountDownLatch(2);

            heartbeatFuture = taskScheduler.scheduleWithFixedDelay(() -> {
                workerRegistrationService.sendHeartbeat();
                heartbeatTicks.countDown();
            }, Duration.ofMillis(15));

            leaseMaintenanceFuture = taskScheduler.scheduleWithFixedDelay(
                    maintenanceTicks::countDown, Duration.ofMillis(15));

            assertThat(heartbeatTicks.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(maintenanceTicks.await(5, TimeUnit.SECONDS)).isTrue();

            Worker refreshed = workerRepository.findById(workerId).orElseThrow();
            assertThat(refreshed.getLastHeartbeatAt()).isAfterOrEqualTo(initialHeartbeat);
            assertThat(redisTemplate.opsForValue().get(RedisKeys.workerHeartbeat(workerId)))
                    .contains("\"status\":\"ACTIVE\"");
        } finally {
            releaseBlockers.countDown();
            for (ScheduledFuture<?> f : blockerFutures) {
                if (f != null) {
                    f.cancel(true);
                }
            }
            if (heartbeatFuture != null) {
                heartbeatFuture.cancel(true);
            }
            if (leaseMaintenanceFuture != null) {
                leaseMaintenanceFuture.cancel(true);
            }
        }
    }

    @Test
    void fixedDelayTasksNeverOverlapSelfAcrossPooledSchedulerThreads() throws Exception {
        AtomicInteger active = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);
        CountDownLatch completedRuns = new CountDownLatch(4);

        ScheduledFuture<?> future = taskScheduler.scheduleWithFixedDelay(() -> {
            int inFlight = active.incrementAndGet();
            maxConcurrent.accumulateAndGet(inFlight, Math::max);
            try {
                completedRuns.countDown();
                // Yield briefly inside each run while remaining below fixedDelay overlap threshold
                Thread.onSpinWait();
            } finally {
                active.decrementAndGet();
            }
        }, Duration.ofMillis(5));

        try {
            assertThat(completedRuns.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(maxConcurrent.get()).isEqualTo(1);
        } finally {
            future.cancel(true);
        }
    }
}
