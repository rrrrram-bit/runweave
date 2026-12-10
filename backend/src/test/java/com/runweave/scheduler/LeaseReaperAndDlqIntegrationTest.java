package com.runweave.scheduler;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.*;
import com.runweave.common.redis.RedisKeys;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.*;
import com.runweave.outbox.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("scheduler")
class LeaseReaperAndDlqIntegrationTest {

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

    @Autowired private LeaseReaperService leaseReaperService;
    @Autowired private RedisQueueService redisQueueService;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private DeadLetterJobRepository dlqRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;
    private String workerId;

    @BeforeEach
    void cleanState() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();

        User u = new User();
        u.setEmail("reaper-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Reaper Tester");
        u.setRole(Role.USER);
        testUser = userRepository.save(u);

        workerId = "worker-" + UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO workers (id, hostname, status, max_concurrency) VALUES (?, 'localhost', 'ACTIVE', 10)",
                workerId
        );
    }

    @Test
    void reclaimsExpiredExecutionForRetryAndRemovesStaleRedisLease() {
        RunningFixture fix = createRunningJob(3, 0, Instant.now().minusSeconds(10));
        redisQueueService.registerLease(fix.job().getId(), fix.executionId(), Instant.now().minusSeconds(10).toEpochMilli());

        leaseReaperService.reapExpiredLeases();

        Job updated = jobRepository.findById(fix.job().getId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(updated.getRetryCount()).isEqualTo(1);
        assertThat(updated.getActiveExecutionId()).isNull();
        assertThat(updated.getLeaseOwner()).isNull();
        assertThat(updated.getLeaseExpiresAt()).isNull();
        assertThat(updated.getNextRunAt()).isNotNull();

        JobExecution exec = executionRepository.findById(fix.executionId()).orElseThrow();
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.TIMED_OUT);
        assertThat(outboxEventRepository.findAll()).hasSize(1);
        assertThat(redisTemplate.opsForZSet().score(RedisKeys.LEASES, fix.job().getId() + ":" + fix.executionId())).isNull();
    }

    @Test
    void exhaustedRetriesProduceDlqRecordAtomicallyAndPreserveUniqueness() {
        RunningFixture fix = createRunningJob(2, 2, Instant.now().minusSeconds(10));
        redisQueueService.registerLease(fix.job().getId(), fix.executionId(), Instant.now().minusSeconds(10).toEpochMilli());

        leaseReaperService.reapExpiredLeases();

        Job updated = jobRepository.findById(fix.job().getId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.DEAD_LETTER);
        assertThat(updated.getActiveExecutionId()).isNull();
        assertThat(updated.getLeaseOwner()).isNull();

        DeadLetterJob dlq = dlqRepository.findByJobIdAndReprocessedAtIsNull(fix.job().getId()).orElseThrow();
        assertThat(dlq.getLastExecutionId()).isEqualTo(fix.executionId());
        assertThat(dlq.getTotalAttempts()).isEqualTo(3);
        assertThat(dlq.getFailureReason()).contains("Worker lease expired");
        assertThat(dlq.getJobSnapshot()).containsEntry("jobId", fix.job().getId().toString());

        // Partial unique index prevents a second unresolved DLQ entry for the same job
        DeadLetterJob duplicate = new DeadLetterJob();
        duplicate.setJobId(fix.job().getId());
        duplicate.setLastExecutionId(fix.executionId());
        duplicate.setJobSnapshot(Map.of("jobId", fix.job().getId().toString()));
        duplicate.setFailureReason("Duplicate");
        duplicate.setTotalAttempts(3);
        assertThatThrownBy(() -> dlqRepository.saveAndFlush(duplicate))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void workerLeaseRenewalRacingWithReaperIsSafeAndRepairsRedisLease() {
        RunningFixture fix = createRunningJob(3, 0, Instant.now().plusSeconds(50));
        // Stale Redis lease claims it expired, while PG was already renewed
        redisQueueService.registerLease(fix.job().getId(), fix.executionId(), Instant.now().minusSeconds(10).toEpochMilli());

        leaseReaperService.reapExpiredLeases();

        Job unchanged = jobRepository.findById(fix.job().getId()).orElseThrow();
        assertThat(unchanged.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(unchanged.getActiveExecutionId()).isEqualTo(fix.executionId());

        Double repairedScore = redisTemplate.opsForZSet().score(
                RedisKeys.LEASES, fix.job().getId() + ":" + fix.executionId());
        assertThat(repairedScore).isNotNull();
        assertThat(repairedScore.longValue()).isGreaterThan(Instant.now().toEpochMilli());
    }

    @Test
    void recoversMissingRedisLeaseViaPostgresFallbackScan() {
        RunningFixture fix = createRunningJob(3, 0, Instant.now().minusSeconds(10));
        // Do NOT register in Redis

        leaseReaperService.reapExpiredLeases();

        Job updated = jobRepository.findById(fix.job().getId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(updated.getRetryCount()).isEqualTo(1);
    }

    @Test
    void concurrentReapersCannotReclaimSameExecutionTwice() throws Exception {
        RunningFixture fix = createRunningJob(3, 0, Instant.now().minusSeconds(10));
        redisQueueService.registerLease(fix.job().getId(), fix.executionId(), Instant.now().minusSeconds(10).toEpochMilli());

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate = new CountDownLatch(1);
        Future<?> f1 = pool.submit(() -> { gate.await(); leaseReaperService.reapExpiredLeases(); return null; });
        Future<?> f2 = pool.submit(() -> { gate.await(); leaseReaperService.reapExpiredLeases(); return null; });

        gate.countDown();
        f1.get(10, TimeUnit.SECONDS);
        f2.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        Job updated = jobRepository.findById(fix.job().getId()).orElseThrow();
        assertThat(updated.getRetryCount()).isEqualTo(1);
        assertThat(outboxEventRepository.findAll()).hasSize(1);
    }

    @Test
    void removesStaleRedisLeaseMemberWhenDifferentValidExecutionIsActive() {
        RunningFixture fix = createRunningJob(3, 0, Instant.now().plusSeconds(60));
        UUID staleExecId = UUID.randomUUID();
        redisQueueService.registerLease(fix.job().getId(), staleExecId, Instant.now().minusSeconds(30).toEpochMilli());

        leaseReaperService.reapExpiredLeases();

        Job unchanged = jobRepository.findById(fix.job().getId()).orElseThrow();
        assertThat(unchanged.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(unchanged.getActiveExecutionId()).isEqualTo(fix.executionId());

        // Stale member removed, valid active execution repaired in Redis
        assertThat(redisTemplate.opsForZSet().score(
                RedisKeys.LEASES, fix.job().getId() + ":" + staleExecId)).isNull();
        Double activeScore = redisTemplate.opsForZSet().score(
                RedisKeys.LEASES, fix.job().getId() + ":" + fix.executionId());
        assertThat(activeScore).isNotNull();
        assertThat(activeScore.longValue()).isGreaterThan(Instant.now().toEpochMilli());
    }

    private record RunningFixture(Job job, UUID executionId) {}

    private RunningFixture createRunningJob(int maxRetries, int retryCount, Instant leaseExpiresAt) {
        UUID leaseToken = UUID.randomUUID();
        Job job = new Job();
        job.setCreatedBy(testUser.getId());
        job.setName("Reaper Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.RUNNING);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(maxRetries);
        job.setRetryCount(retryCount);
        job.setInitialBackoffMs(1000L);
        job.setBackoffMultiplier(2.0);
        job.setLeaseOwner(workerId);
        job.setLeaseEpoch(1L);
        job.setLeaseToken(leaseToken);
        job.setLeaseExpiresAt(leaseExpiresAt);
        job.setPayload(Map.of("k", "v"));
        job = jobRepository.save(job);

        UUID execId = UUID.randomUUID();
        JobExecution exec = new JobExecution();
        exec.setId(execId);
        exec.setJobId(job.getId());
        exec.setWorkerId(workerId);
        exec.setLeaseEpoch(1L);
        exec.setLeaseToken(leaseToken);
        exec.setAttemptNumber(retryCount + 1);
        exec.setStatus(ExecutionStatus.RUNNING);
        executionRepository.save(exec);

        jdbcTemplate.update("UPDATE jobs SET active_execution_id = ? WHERE id = ?", execId, job.getId());
        jdbcTemplate.update("UPDATE workers SET active_jobs = active_jobs + 1 WHERE id = ?", workerId);
        return new RunningFixture(jobRepository.findById(job.getId()).orElseThrow(), execId);
    }
}
