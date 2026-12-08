package com.runweave.scheduler;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.*;
import com.runweave.common.redis.RedisKeys;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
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

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("scheduler")
class RedisReconciliationIntegrationTest {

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

    @Autowired private RedisReconciliationService reconciliationService;
    @Autowired private RedisQueueService redisQueueService;
    @Autowired private JobRepository jobRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private RunWeaveProperties properties;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;

    @BeforeEach
    void cleanState() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM users");
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();

        User u = new User();
        u.setEmail("reconcile-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Reconcile Tester");
        u.setRole(Role.USER);
        testUser = userRepository.save(u);
    }

    @Test
    void restoresMissingStaleQueuedJobAndDoesNotDuplicateExisting() {
        Job missingJob = createStaleQueuedJob("missing-job", JobPriority.HIGH);
        Job existingJob = createStaleQueuedJob("existing-job", JobPriority.NORMAL);

        redisQueueService.atomicEnqueueReady(existingJob.getId(), JobPriority.NORMAL);

        int restored = reconciliationService.reconcileStaleQueuedJobs();

        assertThat(restored).isEqualTo(1);
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.HIGH), 0, -1))
                .containsExactly(missingJob.getId().toString());
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.NORMAL), 0, -1))
                .containsExactly(existingJob.getId().toString());
    }

    @Test
    void recoversAfterCompleteRedisQueueLoss() {
        Job j1 = createStaleQueuedJob("lost-1", JobPriority.CRITICAL);
        Job j2 = createStaleQueuedJob("lost-2", JobPriority.LOW);

        redisQueueService.atomicEnqueueReady(j1.getId(), JobPriority.CRITICAL);
        redisQueueService.atomicEnqueueReady(j2.getId(), JobPriority.LOW);

        // Simulate complete Redis data loss
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();
        assertThat(redisTemplate.opsForSet().size(RedisKeys.QUEUED_SET)).isZero();

        int restored = reconciliationService.reconcileStaleQueuedJobs();

        assertThat(restored).isEqualTo(2);
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, j1.getId().toString())).isTrue();
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, j2.getId().toString())).isTrue();
    }

    @Test
    void redisFailureDoesNotCorruptPostgresState() {
        Job stale = createStaleQueuedJob("redis-down", JobPriority.NORMAL);

        RedisQueueService failingRedis = mock(RedisQueueService.class);
        doThrow(new RuntimeException("Redis down")).when(failingRedis).atomicEnqueueReady(any(), any());

        RedisReconciliationService serviceWithFailingRedis = new RedisReconciliationService(
                jobRepository, failingRedis, properties);
        int restored = serviceWithFailingRedis.reconcileStaleQueuedJobs();

        assertThat(restored).isZero();
        Job unchanged = jobRepository.findById(stale.getId()).orElseThrow();
        assertThat(unchanged.getStatus()).isEqualTo(JobStatus.QUEUED);
    }

    private Job createStaleQueuedJob(String name, JobPriority priority) {
        Job j = new Job();
        j.setCreatedBy(testUser.getId());
        j.setName(name);
        j.setJobType(JobType.DATA_SYNC);
        j.setPriority(priority);
        j.setStatus(JobStatus.QUEUED);
        j.setScheduleType(ScheduleType.IMMEDIATE);
        j.setPayload(Map.of("k", "v"));
        j = jobRepository.save(j);

        jdbcTemplate.update(
                "UPDATE jobs SET updated_at = clock_timestamp() - INTERVAL '120 seconds' WHERE id = ?",
                j.getId()
        );
        return j;
    }
}
