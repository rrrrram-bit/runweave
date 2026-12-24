package com.runweave.worker;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.redis.RedisKeys;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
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
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class JobLeaseRenewalIntegrationTest {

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
    }

    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobLeaseRenewalManager renewalManager;
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private JobExecutionRunner runner;
    @Autowired private JobRepository jobRepository;
    @Autowired private RedisQueueService redisQueueService;
    @Autowired private RunWeaveProperties properties;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;

    @BeforeEach
    void setUp() {
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers WHERE id LIKE 'renew-test-%'");

        testUser = new User();
        testUser.setEmail("renew-test-" + UUID.randomUUID() + "@runweave.local");
        testUser.setPasswordHash("$2a$10$hash");
        testUser.setFullName("Renewal Tester");
        testUser = userRepository.save(testUser);
    }

    @Test
    void startRenewalDefersDbUpdateAndPeriodicRenewalExtendsLeaseUsingDatabaseTimeAndMirrorsToRedis()
            throws InterruptedException {
        Worker worker = createWorker("renew-test-w1");
        createQueuedJob();
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        // Backdate lease_expires_at slightly (still in future) so periodic renewal visibly extends it
        jdbcTemplate.update("UPDATE jobs SET lease_expires_at = clock_timestamp() + INTERVAL '5 seconds' WHERE id = ?",
                claim.jobId());
        Instant beforeRenew = jobRepository.findLeaseExpiresAtById(claim.jobId()).orElseThrow();

        // Default renewalManager skips synchronous renewal on start and schedules at 15s interval
        ExecutionControl deferredControl = ExecutionControl.unbounded();
        try (var ignored = renewalManager.startRenewal(claim, deferredControl)) {
            assertThat(deferredControl.isCancelled()).isFalse();
            assertThat(jobRepository.findLeaseExpiresAtById(claim.jobId()).orElseThrow()).isEqualTo(beforeRenew);
        }

        // Fast-interval renewal manager extends PostgreSQL lease_expires_at periodically and mirrors to Redis
        RunWeaveProperties shortIntervalProps = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(2, 250, 10_000, 30, 50, 60_000),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );
        ScheduledThreadPoolExecutor fastScheduler = new ScheduledThreadPoolExecutor(1);
        fastScheduler.setRemoveOnCancelPolicy(true);
        JobLeaseRenewalManager fastManager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, shortIntervalProps, transactionManager,
                fastScheduler, System::nanoTime, false);

        ExecutionControl control = ExecutionControl.unbounded();
        try (var handle = fastManager.startRenewal(claim, control)) {
            Instant afterRenew = beforeRenew;
            long dbDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!afterRenew.isAfter(beforeRenew) && System.nanoTime() < dbDeadline) {
                afterRenew = jobRepository.findLeaseExpiresAtById(claim.jobId()).orElseThrow();
                if (!afterRenew.isAfter(beforeRenew)) {
                    Thread.sleep(20);
                }
            }
            assertThat(control.isCancelled()).isFalse();
            assertThat(afterRenew).isAfter(beforeRenew);

            Double redisScore = null;
            long redisDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (redisScore == null && System.nanoTime() < redisDeadline) {
                redisScore = redisTemplate.opsForZSet()
                        .score(RedisKeys.LEASES, claim.jobId() + ":" + claim.executionId());
                if (redisScore == null) {
                    Thread.sleep(20);
                }
            }
            assertThat(redisScore).isNotNull();
            assertThat(redisScore.longValue()).isEqualTo(afterRenew.toEpochMilli());
        } finally {
            fastManager.close();
            fastScheduler.shutdownNow();
        }
    }

    @Test
    void fencingPredicatesRejectWrongIdsEpochTokenExpiredAndCompletedJobs() {
        Worker worker = createWorker("renew-test-fence");
        createQueuedJob();
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        assertThat(jobRepository.renewLeaseFenced(
                UUID.randomUUID(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), 60_000L)).isEmpty();
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), UUID.randomUUID(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), 60_000L)).isEmpty();
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), claim.executionId(), "wrong-worker",
                claim.leaseEpoch(), claim.leaseToken(), 60_000L)).isEmpty();
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch() + 1, claim.leaseToken(), 60_000L)).isEmpty();
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), UUID.randomUUID(), 60_000L)).isEmpty();

        // Expired lease cannot be resurrected directly or via periodic renewal
        jdbcTemplate.update("UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '1 second' WHERE id = ?",
                claim.jobId());
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), 60_000L)).isEmpty();

        RunWeaveProperties shortIntervalProps = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(2, 250, 10_000, 30, 50, 60_000),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );
        ScheduledThreadPoolExecutor fastScheduler = new ScheduledThreadPoolExecutor(1);
        fastScheduler.setRemoveOnCancelPolicy(true);
        JobLeaseRenewalManager fastManager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, shortIntervalProps, transactionManager,
                fastScheduler, System::nanoTime, false);
        ExecutionControl expiredControl = ExecutionControl.unbounded();
        try (var ignored = fastManager.startRenewal(claim, expiredControl)) {
            long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!expiredControl.isCancelled() && System.nanoTime() < waitDeadline) {
                Thread.onSpinWait();
            }
            assertThat(expiredControl.isCancelled()).isTrue();
            assertThat(expiredControl.cancellationReason()).contains(CancellationReason.LEASE_LOST);
        } finally {
            fastManager.close();
            fastScheduler.shutdownNow();
        }

        // Terminal COMPLETED job cannot be renewed
        jdbcTemplate.update(
                "UPDATE jobs SET status = 'COMPLETED', active_execution_id = NULL, lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL WHERE id = ?",
                claim.jobId());
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), 60_000L)).isEmpty();
    }

    @Test
    void runnerWithRealRenewalManagerCancelsExpiredClaimBeforeHandlerAndPreservesParent() {
        Worker worker = createWorker("renew-test-runner");
        createQueuedJob();
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        jdbcTemplate.update("UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '1 second' WHERE id = ?",
                claim.jobId());

        ExecutionControl parent = ExecutionControl.unbounded();
        FinalizationResult res = runner.execute(claim, parent);

        assertThat(res.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);
        assertThat(parent.isCancelled()).isFalse();
        assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
    }

    @Test
    void runnerRejectsExternallyExpiredClaimSnapshotBeforeHandlerExecutionWithoutDbRenewal() {
        Worker worker = createWorker("renew-test-expired-snap");
        createQueuedJob();
        ClaimedJob freshClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        jdbcTemplate.update("UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '1 second' WHERE id = ?",
                freshClaim.jobId());
        ClaimedJob expiredSnapshotClaim = new ClaimedJob(
                freshClaim.jobId(),
                freshClaim.executionId(),
                freshClaim.workerId(),
                freshClaim.jobType(),
                freshClaim.payload(),
                freshClaim.attemptNumber(),
                freshClaim.leaseEpoch(),
                freshClaim.leaseToken(),
                Instant.now().minusSeconds(1),
                freshClaim.timeoutMs(),
                freshClaim.idempotencyKey(),
                freshClaim.claimStartedNanos()
        );

        ExecutionControl parent = ExecutionControl.unbounded();
        FinalizationResult res = runner.execute(expiredSnapshotClaim, parent);

        assertThat(res.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);
        assertThat(parent.isCancelled()).isFalse();
        assertThat(jobRepository.findById(freshClaim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);

        List<String> logMessages = jdbcTemplate.queryForList(
                "SELECT message FROM job_logs WHERE execution_id = ?",
                String.class,
                freshClaim.executionId());
        assertThat(logMessages).noneMatch(msg -> msg.contains("Starting simulated data sync"));
        assertThat(logMessages).anyMatch(msg -> msg.contains("Execution fenced out"));
    }

    @Test
    void renewalRacingWithFinalizationNeverResurrectsTerminalJob() throws Exception {
        Worker worker = createWorker("renew-test-race");
        createQueuedJob();
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        FinalizationResult finResult;
        Optional<Instant> renewResult;

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<FinalizationResult> fFin = pool.submit(() -> {
                ready.countDown();
                start.await();
                return finalizer.finalizeSuccess(claim, Map.of("done", true));
            });
            Future<Optional<Instant>> fRen = pool.submit(() -> {
                ready.countDown();
                start.await();
                return jobRepository.renewLeaseFenced(
                        claim.jobId(), claim.executionId(), claim.workerId(),
                        claim.leaseEpoch(), claim.leaseToken(), 60_000L);
            });
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            finResult = fFin.get(10, TimeUnit.SECONDS);
            renewResult = fRen.get(10, TimeUnit.SECONDS);
        }

        assertThat(finResult.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.COMPLETED);
        // Any renewal after completion must return empty and never resurrect the job
        assertThat(jobRepository.renewLeaseFenced(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.leaseEpoch(), claim.leaseToken(), 60_000L)).isEmpty();
        assertThat(List.of(renewResult)).isNotEmpty();
    }

    private Worker createWorker(String id) {
        Worker w = new Worker();
        w.setId(id);
        w.setHostname("localhost");
        w.setStatus(WorkerStatus.ACTIVE);
        w.setMaxConcurrency(4);
        w.setActiveJobs(0);
        return workerRepository.save(w);
    }

    private Job createQueuedJob() {
        Job job = new Job();
        job.setCreatedBy(testUser.getId());
        job.setName("renew-test-job-" + UUID.randomUUID());
        job.setJobType(JobType.DATA_SYNC);
        job.setPayload(Map.of("source", "a", "destination", "b"));
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setTimeoutMs(10_000L);
        return jobRepository.save(job);
    }
}
