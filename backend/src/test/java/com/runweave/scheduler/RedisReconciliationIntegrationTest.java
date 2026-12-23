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

    @Test
    void prunesStaleCompletedCancelledAndRunningEntriesWithoutDroppingValidQueuedJobs() {
        Job validQueued = createStaleQueuedJob("valid-queued", JobPriority.HIGH);
        Job completedJob = createJobWithStatus("completed-job", JobStatus.COMPLETED, JobPriority.NORMAL);
        Job cancelledJob = createJobWithStatus("cancelled-job", JobStatus.CANCELLED, JobPriority.LOW);
        Job runningJob = createJobWithStatus("running-job", JobStatus.RUNNING, JobPriority.CRITICAL);
        Job validDelayed = createJobWithStatus("valid-delayed", JobStatus.RETRY_SCHEDULED, JobPriority.NORMAL);
        UUID deletedId = UUID.randomUUID();

        // Accumulate stale entries + valid entry in Redis ready & delayed structures
        assertThat(redisQueueService.atomicEnqueueReady(validQueued.getId(), JobPriority.HIGH)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(completedJob.getId(), JobPriority.NORMAL)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(cancelledJob.getId(), JobPriority.LOW)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(runningJob.getId(), JobPriority.CRITICAL)).isTrue();
        assertThat(redisQueueService.atomicEnqueueReady(deletedId, JobPriority.NORMAL)).isTrue();

        long futureMs = System.currentTimeMillis() + 60_000L;
        redisQueueService.addDelayed(validDelayed.getId(), futureMs);
        redisQueueService.addDelayed(completedJob.getId(), futureMs);

        // Sweeping prunes stale entries while preserving valid QUEUED & RETRY_SCHEDULED entries
        reconciliationService.reconcileStaleQueuedJobs();

        assertThat(redisTemplate.opsForSet().members(RedisKeys.QUEUED_SET))
                .containsExactly(validQueued.getId().toString());
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.HIGH), 0, -1))
                .containsExactly(validQueued.getId().toString());
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.NORMAL), 0, -1)).isEmpty();
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.LOW), 0, -1)).isEmpty();
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.CRITICAL), 0, -1)).isEmpty();

        assertThat(redisTemplate.opsForZSet().score(RedisKeys.DELAYED_QUEUE, completedJob.getId().toString())).isNull();
        assertThat(redisTemplate.opsForZSet().score(RedisKeys.DELAYED_QUEUE, validDelayed.getId().toString())).isNotNull();

        // Now if runningJob retries and returns to stale QUEUED, it is no longer blocked in QUEUED_SET and reconciles cleanly
        jdbcTemplate.update(
                "UPDATE jobs SET status = 'QUEUED', active_execution_id = NULL, updated_at = clock_timestamp() - INTERVAL '120 seconds' WHERE id = ?",
                runningJob.getId()
        );
        int restored = reconciliationService.reconcileStaleQueuedJobs();
        assertThat(restored).isEqualTo(1);
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.CRITICAL), 0, -1))
                .containsExactly(runningJob.getId().toString());
    }

    @Test
    void pruningSamplesAcrossLowerPrioritiesAndListTailsWhenCriticalHeadExceedsBatchSize() {
        // Fill CRITICAL with more valid QUEUED jobs than batchSize (100) so head-only scanning would starve LOW/tails
        for (int i = 0; i < 120; i++) {
            Job criticalQueued = createStaleQueuedJob("critical-queued-" + i, JobPriority.CRITICAL);
            assertThat(redisQueueService.atomicEnqueueReady(criticalQueued.getId(), JobPriority.CRITICAL)).isTrue();
        }
        Job staleLowCompleted = createJobWithStatus("low-completed-stale", JobStatus.COMPLETED, JobPriority.LOW);
        assertThat(redisQueueService.atomicEnqueueReady(staleLowCompleted.getId(), JobPriority.LOW)).isTrue();

        reconciliationService.pruneStaleRedisEntries(100);

        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.QUEUED_SET, staleLowCompleted.getId().toString()))
                .isFalse();
        assertThat(redisTemplate.opsForList().range(RedisKeys.readyQueue(JobPriority.LOW), 0, -1)).isEmpty();
    }

    private Job createStaleQueuedJob(String name, JobPriority priority) {
        return createJobWithStatus(name, JobStatus.QUEUED, priority);
    }

    private Job createJobWithStatus(String name, JobStatus status, JobPriority priority) {
        Job j = new Job();
        j.setCreatedBy(testUser.getId());
        j.setName(name);
        j.setJobType(JobType.DATA_SYNC);
        j.setPriority(priority);
        j.setStatus(status);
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
