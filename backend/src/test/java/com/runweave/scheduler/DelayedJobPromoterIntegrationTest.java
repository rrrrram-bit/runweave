package com.runweave.scheduler;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.*;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("scheduler")
class DelayedJobPromoterIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("runweave.scheduler.promote-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.reaper-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.reconcile-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.outbox-poll-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.initial-delay-ms", () -> 600_000);
    }

    @Autowired private DelayedJobPromoter delayedJobPromoter;
    @Autowired private DelayedJobPromotionService promotionService;
    @Autowired private JobRepository jobRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private RunWeaveProperties properties;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;

    @BeforeEach
    void cleanDb() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM users");

        User u = new User();
        u.setEmail("promoter-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Promoter Tester");
        u.setRole(Role.USER);
        testUser = userRepository.save(u);
    }

    @Test
    void promotesDuePendingAndRetryScheduledAndLeavesFutureUntouched() {
        Job duePending = createJob("due-pending", JobStatus.PENDING, Instant.now().minusSeconds(5), JobPriority.HIGH);
        Job dueRetry = createJob("due-retry", JobStatus.RETRY_SCHEDULED, Instant.now().minusSeconds(2), JobPriority.NORMAL);
        Job futurePending = createJob("future", JobStatus.PENDING, Instant.now().plusSeconds(120), JobPriority.LOW);

        delayedJobPromoter.promoteDueJobs();

        Job p = jobRepository.findById(duePending.getId()).orElseThrow();
        Job r = jobRepository.findById(dueRetry.getId()).orElseThrow();
        Job f = jobRepository.findById(futurePending.getId()).orElseThrow();

        assertThat(p.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(p.getNextRunAt()).isNull();
        assertThat(r.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(r.getNextRunAt()).isNull();
        assertThat(f.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(f.getNextRunAt()).isNotNull();

        List<OutboxEvent> events = outboxEventRepository.findAll();
        assertThat(events).hasSize(2);
        assertThat(events).extracting(OutboxEvent::getAggregateId)
                .containsExactlyInAnyOrder(duePending.getId(), dueRetry.getId());
        assertThat(events).allSatisfy(e -> assertThat(e.getEventType()).isEqualTo("JOB_ENQUEUE_READY"));
    }

    @Test
    void concurrentPromotionDoesNotDuplicateOutboxEvents() throws Exception {
        for (int i = 0; i < 10; i++) {
            createJob("concurrent-" + i, JobStatus.PENDING, Instant.now().minusSeconds(5), JobPriority.NORMAL);
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate = new CountDownLatch(1);
        Future<Integer> f1 = pool.submit(() -> { gate.await(); return promotionService.promoteDueJobsBatch(10); });
        Future<Integer> f2 = pool.submit(() -> { gate.await(); return promotionService.promoteDueJobsBatch(10); });

        gate.countDown();
        int totalPromoted = f1.get(10, TimeUnit.SECONDS) + f2.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        assertThat(totalPromoted).isEqualTo(10);
        assertThat(outboxEventRepository.findAll()).hasSize(10);
    }

    @Test
    void promotesDueJobsFromPostgresWhenRedisPopFails() {
        Job due = createJob("redis-down-due", JobStatus.PENDING, Instant.now().minusSeconds(5), JobPriority.HIGH);

        RedisQueueService failingRedis = org.mockito.Mockito.mock(RedisQueueService.class);
        org.mockito.Mockito.doThrow(new RuntimeException("Redis restarting"))
                .when(failingRedis).popDueDelayed(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyInt());

        DelayedJobPromoter promoterWithDownRedis = new DelayedJobPromoter(promotionService, failingRedis, properties);
        promoterWithDownRedis.promoteDueJobs();

        Job updated = jobRepository.findById(due.getId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(updated.getNextRunAt()).isNull();
        assertThat(outboxEventRepository.findAll())
                .extracting(OutboxEvent::getAggregateId)
                .containsExactly(due.getId());
    }

    private Job createJob(String name, JobStatus status, Instant nextRunAt, JobPriority priority) {
        Job j = new Job();
        j.setCreatedBy(testUser.getId());
        j.setName(name);
        j.setJobType(JobType.DATA_SYNC);
        j.setPriority(priority);
        j.setStatus(status);
        j.setScheduleType(ScheduleType.DELAYED);
        j.setScheduledAt(nextRunAt);
        j.setNextRunAt(nextRunAt);
        j.setPayload(Map.of("x", 1));
        return jobRepository.save(j);
    }
}
