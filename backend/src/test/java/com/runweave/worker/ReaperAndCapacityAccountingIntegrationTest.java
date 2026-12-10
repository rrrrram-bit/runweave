package com.runweave.worker;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.redis.RedisKeys;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.OutboxPublisher;
import com.runweave.scheduler.LeaseReaperService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.scheduler.initial-delay-ms=600000",
        "runweave.worker.heartbeat-initial-delay-ms=600000"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class ReaperAndCapacityAccountingIntegrationTest {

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
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private JobLeaseService jobLeaseService;
    @Autowired private LeaseReaperService leaseReaperService;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private DeadLetterJobRepository dlqRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private OutboxPublisher outboxPublisher;
    @Autowired private UserRepository userRepository;
    @Autowired private RunWeaveProperties properties;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private PlatformTransactionManager transactionManager;

    private User testUser;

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
        u.setEmail("phase5d-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Phase 5D Tester");
        u.setRole(Role.USER);
        testUser = userRepository.save(u);
    }

    @Test
    void reclaimsExpiredExecutionAndDecrementsActiveDrainingAndOfflineWorkersOnce() {
        for (WorkerStatus status : List.of(WorkerStatus.ACTIVE, WorkerStatus.DRAINING, WorkerStatus.OFFLINE)) {
            Worker worker = createWorker("reaper-" + status.name().toLowerCase(), WorkerStatus.ACTIVE, 3);
            Job job = createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
            ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);

            if (status != WorkerStatus.ACTIVE) {
                jdbcTemplate.update("UPDATE workers SET status = ? WHERE id = ?", status.name(), worker.getId());
            }
            expireLease(claim.jobId());

            JobLeaseService.ReclaimResult result = jobLeaseService.tryReclaimExpiredLease(
                    claim.jobId(), claim.executionId(), claim.leaseEpoch());

            assertThat(result.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
            assertThat(executionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                    .isEqualTo(ExecutionStatus.TIMED_OUT);
        }
    }

    @Test
    void nonExpiredLeaseIsNotReclaimedAndRevalidatesClockTimestampAfterLocking() throws Exception {
        Worker worker = createWorker("reaper-clock", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        // 1. Valid lease is not reclaimed
        JobLeaseService.ReclaimResult validResult = jobLeaseService.tryReclaimExpiredLease(
                claim.jobId(), claim.executionId(), claim.leaseEpoch());
        assertThat(validResult.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.STILL_VALID);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);

        // 2. Lease is expired when candidate scan sees it, but extended before reaper acquires the job lock
        expireLease(claim.jobId());
        CountDownLatch tx1LockedAndExtended = new CountDownLatch(1);
        CountDownLatch allowTx1Commit = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> holder = pool.submit(() -> {
                new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                    jobRepository.lockByIdForFinalization(claim.jobId()).orElseThrow();
                    jdbcTemplate.update(
                            "UPDATE jobs SET lease_expires_at = clock_timestamp() + INTERVAL '30 seconds' WHERE id = ?",
                            claim.jobId());
                    tx1LockedAndExtended.countDown();
                    try {
                        if (!allowTx1Commit.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting for reaper lock contention");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Interrupted waiting to commit tx1", e);
                    }
                });
            });

            assertThat(tx1LockedAndExtended.await(5, TimeUnit.SECONDS)).isTrue();
            Future<JobLeaseService.ReclaimResult> reaperFuture = pool.submit(() ->
                    jobLeaseService.tryReclaimExpiredLease(
                            claim.jobId(), claim.executionId(), claim.leaseEpoch()));

            // Deterministically wait until PostgreSQL reports the reaper transaction is blocked on the jobs row lock
            long lockWaitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            boolean reaperWaitingOnLock = false;
            while (System.nanoTime() < lockWaitDeadline) {
                Integer waitingCount = jdbcTemplate.queryForObject("""
                        SELECT COUNT(*)
                        FROM pg_stat_activity
                        WHERE state = 'active'
                          AND wait_event_type = 'Lock'
                          AND pid <> pg_backend_pid()
                          AND query LIKE '%FROM jobs WHERE id = %FOR UPDATE%'
                        """, Integer.class);
                if (waitingCount != null && waitingCount >= 1) {
                    reaperWaitingOnLock = true;
                    break;
                }
                Thread.onSpinWait();
            }
            assertThat(reaperWaitingOnLock).isTrue();
            allowTx1Commit.countDown();

            holder.get(10, TimeUnit.SECONDS);
            JobLeaseService.ReclaimResult afterLockResult = reaperFuture.get(10, TimeUnit.SECONDS);

            assertThat(afterLockResult.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.STILL_VALID);
            assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void retryableExpiredExecutionTransitionsAtomicallyWithSingleRetryIncrementAndDelayedOutbox() {
        Worker worker = createWorker("reaper-retry", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(3, 1, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(claim.jobId());

        leaseReaperService.reapExpiredLeases();

        Job updated = jobRepository.findById(claim.jobId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(updated.getRetryCount()).isEqualTo(2);
        assertThat(updated.getNextRunAt()).isNotNull();
        assertThat(updated.getActiveExecutionId()).isNull();
        assertThat(updated.getLeaseOwner()).isNull();
        assertThat(updated.getLeaseToken()).isNull();
        assertThat(updated.getLeaseExpiresAt()).isNull();

        JobExecution exec = executionRepository.findById(claim.executionId()).orElseThrow();
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.TIMED_OUT);
        assertThat(exec.getFinishedAt()).isNotNull();
        assertThat(outboxEventRepository.findAll()).hasSize(1);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void exhaustedRetriesCreateDlqAtomicallyWithRedactedPayloadAndReleaseCapacity() {
        Worker worker = createWorker("reaper-dlq", WorkerStatus.ACTIVE, 2);
        createQueuedJob(2, 2, Map.of("source", "a", "api_key", "super-secret-value"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(claim.jobId());

        leaseReaperService.reapExpiredLeases();

        Job updated = jobRepository.findById(claim.jobId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.DEAD_LETTER);
        assertThat(updated.getActiveExecutionId()).isNull();
        assertThat(updated.getLeaseOwner()).isNull();
        assertThat(updated.getLeaseToken()).isNull();
        assertThat(updated.getLeaseExpiresAt()).isNull();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();

        DeadLetterJob dlq = dlqRepository.findByJobIdAndReprocessedAtIsNull(claim.jobId()).orElseThrow();
        assertThat(dlq.getLastExecutionId()).isEqualTo(claim.executionId());
        assertThat(dlq.getStackTrace()).isNull();
        assertThat(dlq.getFailureReason()).contains("Worker lease expired");
        @SuppressWarnings("unchecked")
        Map<String, Object> payloadSnapshot = (Map<String, Object>) dlq.getJobSnapshot().get("payload");
        assertThat(payloadSnapshot).containsEntry("api_key", "[REDACTED]");
    }

    @Test
    void failedWorkerCapacityDecrementRollsBackAllReclamationMutations() {
        Worker worker = createWorker("reaper-rollback", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(claim.jobId());

        // Case 1: active_jobs = 0 in DB -> conditional decrement updates 0 rows -> full rollback
        jdbcTemplate.update("UPDATE workers SET active_jobs = 0 WHERE id = ?", worker.getId());
        assertThatThrownBy(() -> jobLeaseService.tryReclaimExpiredLease(
                claim.jobId(), claim.executionId(), claim.leaseEpoch()))
                .isInstanceOf(IllegalStateException.class);

        assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(executionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(outboxEventRepository.findAll()).isEmpty();
        assertThat(dlqRepository.findAll()).isEmpty();

        // Case 2: restore active_jobs = 1, simulate DB error on releaseCapacity for DLQ path -> full rollback
        jdbcTemplate.update("UPDATE workers SET active_jobs = 1 WHERE id = ?", worker.getId());
        jdbcTemplate.update("UPDATE jobs SET retry_count = max_retries WHERE id = ?", claim.jobId());
        WorkerRepository failingWorkerRepo = (WorkerRepository) Proxy.newProxyInstance(
                WorkerRepository.class.getClassLoader(),
                new Class<?>[]{WorkerRepository.class},
                (proxy, method, args) -> {
                    if ("releaseCapacity".equals(method.getName())) {
                        throw new DataIntegrityViolationException("Simulated capacity release failure");
                    }
                    try {
                        return method.invoke(workerRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );
        JobLeaseService failingLeaseService = new JobLeaseService(
                jobRepository, failingWorkerRepo, executionRepository, outboxPublisher, dlqRepository, properties);

        assertThatThrownBy(() -> new TransactionTemplate(transactionManager).execute(status ->
                failingLeaseService.tryReclaimExpiredLease(
                        claim.jobId(), claim.executionId(), claim.leaseEpoch())))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(executionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(dlqRepository.findAll()).isEmpty();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
    }

    @Test
    void concurrentReaperInvocationsReclaimOnlyOnceWithNonnegativeConsistentCapacity() throws Exception {
        Worker worker = createWorker("reaper-concurrent", WorkerStatus.ACTIVE, 4);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(claim.jobId());

        int threads = 4;
        CountDownLatch gate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<JobLeaseService.ReclaimResult>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    gate.await();
                    return jobLeaseService.tryReclaimExpiredLease(
                            claim.jobId(), claim.executionId(), claim.leaseEpoch());
                }));
            }
            gate.countDown();

            int reclaimedCount = 0;
            for (Future<JobLeaseService.ReclaimResult> f : futures) {
                if (f.get(10, TimeUnit.SECONDS).outcome() == JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY) {
                    reclaimedCount++;
                }
            }
            assertThat(reclaimedCount).isEqualTo(1);
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
            assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getRetryCount()).isEqualTo(1);
            assertThat(outboxEventRepository.findAll()).hasSize(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void reaperRacingWithNormalSuccessAndFailureFinalizationHasExactlyOneWinner() throws Exception {
        // 1. Reaper vs finalizeSuccess on expired lease: reaper wins, former worker fenced out
        Worker worker = createWorker("reaper-vs-finalizer", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim1 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(claim1.jobId());

        CountDownLatch gate1 = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<JobLeaseService.ReclaimResult> reaperFuture = pool.submit(() -> {
                gate1.await();
                return jobLeaseService.tryReclaimExpiredLease(
                        claim1.jobId(), claim1.executionId(), claim1.leaseEpoch());
            });
            Future<FinalizationResult> successFuture = pool.submit(() -> {
                gate1.await();
                return finalizer.finalizeSuccess(claim1, Map.of("ok", true));
            });
            gate1.countDown();

            JobLeaseService.ReclaimResult reclaimRes = reaperFuture.get(10, TimeUnit.SECONDS);
            FinalizationResult successRes = successFuture.get(10, TimeUnit.SECONDS);

            assertThat(reclaimRes.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);
            assertThat(successRes.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();

            // Former worker retrying finalization afterward is still fenced out
            assertThat(finalizer.finalizeSuccess(claim1, Map.of("ok", true)).outcome())
                    .isEqualTo(FinalizationOutcome.FENCED_OUT);
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();

            // 2. Reaper vs finalizeFailure on expired lease: reaper wins, former worker fenced out
            createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
            ClaimedJob claim2 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
            expireLease(claim2.jobId());

            CountDownLatch gate2 = new CountDownLatch(1);
            Future<JobLeaseService.ReclaimResult> reaperFuture2 = pool.submit(() -> {
                gate2.await();
                return jobLeaseService.tryReclaimExpiredLease(
                        claim2.jobId(), claim2.executionId(), claim2.leaseEpoch());
            });
            Future<FinalizationResult> failFuture2 = pool.submit(() -> {
                gate2.await();
                return finalizer.finalizeFailure(claim2, "boom", true, false);
            });
            gate2.countDown();

            assertThat(reaperFuture2.get(10, TimeUnit.SECONDS).outcome())
                    .isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);
            assertThat(failFuture2.get(10, TimeUnit.SECONDS).outcome())
                    .isEqualTo(FinalizationOutcome.FENCED_OUT);
            assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void newClaimAfterReclamationReceivesHigherLeaseEpoch() {
        Worker worker = createWorker("reaper-epoch", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob firstClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(firstClaim.jobId());

        JobLeaseService.ReclaimResult reclaimed = jobLeaseService.tryReclaimExpiredLease(
                firstClaim.jobId(), firstClaim.executionId(), firstClaim.leaseEpoch());
        assertThat(reclaimed.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);

        // Promote RETRY_SCHEDULED -> QUEUED and reclaim
        jdbcTemplate.update("UPDATE jobs SET status = 'QUEUED', next_run_at = NULL WHERE id = ?", firstClaim.jobId());
        ClaimedJob secondClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        assertThat(secondClaim.leaseEpoch()).isGreaterThan(firstClaim.leaseEpoch());
        assertThat(secondClaim.executionId()).isNotEqualTo(firstClaim.executionId());
        assertThat(secondClaim.attemptNumber()).isEqualTo(2);

        // Stale first worker cannot finalize the reclaimed/re-claimed job
        assertThat(finalizer.finalizeSuccess(firstClaim, Map.of("stale", true)).outcome())
                .isEqualTo(FinalizationOutcome.FENCED_OUT);
    }

    @Test
    void redisCleanupFailureDoesNotUndoDatabaseReclamation() {
        Worker worker = createWorker("reaper-redis-fail", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        expireLease(claim.jobId());

        RedisQueueService failingRedis = mock(RedisQueueService.class);
        when(failingRedis.findExpiredLeases(anyLong(), anyInt()))
                .thenReturn(List.of(claim.jobId() + ":" + claim.executionId()));
        doThrow(new RedisConnectionFailureException("Redis down on cleanup"))
                .when(failingRedis).removeLease(any(), any());

        LeaseReaperService reaperWithFailingRedis = new LeaseReaperService(
                jobRepository, jobLeaseService, failingRedis, properties);
        reaperWithFailingRedis.reapExpiredLeases();

        assertThat(jobRepository.findById(claim.jobId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(executionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.TIMED_OUT);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void orphanedWorkerReconciliationDoesNotResetActiveExecutionCounts() {
        Worker offlineWithRunning = createWorker("offline-running", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob claim = jobClaimService.tryClaimNext(offlineWithRunning.getId()).orElseThrow();
        jdbcTemplate.update("UPDATE workers SET status = 'OFFLINE' WHERE id = ?", offlineWithRunning.getId());

        Worker offlineIdleWithStaleCount = createWorker("offline-idle", WorkerStatus.OFFLINE, 2);
        jdbcTemplate.update("UPDATE workers SET active_jobs = 1 WHERE id = ?", offlineIdleWithStaleCount.getId());

        int resetRows = new TransactionTemplate(transactionManager)
                .execute(status -> workerRepository.resetOrphanedActiveJobs());

        assertThat(resetRows).isEqualTo(1);
        assertThat(workerRepository.findById(offlineWithRunning.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
        assertThat(workerRepository.findById(offlineIdleWithStaleCount.getId()).orElseThrow().getActiveJobs()).isZero();

        // Running execution on offline worker can still be reclaimed and decremented to 0
        expireLease(claim.jobId());
        leaseReaperService.reapExpiredLeases();
        assertThat(workerRepository.findById(offlineWithRunning.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void postgresExpiredCandidatesAreNotStarvedByStillValidRedisCandidates() {
        Worker validWorker = createWorker("reaper-valid-redis", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "a", "destination", "b"));
        ClaimedJob validClaim = jobClaimService.tryClaimNext(validWorker.getId()).orElseThrow();

        Worker expiredWorker = createWorker("reaper-expired-pg", WorkerStatus.ACTIVE, 2);
        createQueuedJob(3, 0, Map.of("source", "c", "destination", "d"));
        ClaimedJob expiredClaim = jobClaimService.tryClaimNext(expiredWorker.getId()).orElseThrow();
        expireLease(expiredClaim.jobId());

        RedisQueueService skewedRedis = mock(RedisQueueService.class);
        when(skewedRedis.findExpiredLeases(anyLong(), anyInt()))
                .thenReturn(List.of(validClaim.jobId() + ":" + validClaim.executionId()));

        RunWeaveProperties.SchedulerProperties sched = properties.scheduler();
        RunWeaveProperties batchOneProperties = new RunWeaveProperties(
                properties.jwt(),
                properties.worker(),
                new RunWeaveProperties.SchedulerProperties(
                        sched.promoteIntervalMs(),
                        sched.reaperIntervalMs(),
                        sched.reconcileIntervalMs(),
                        sched.leaderTtlMs(),
                        sched.outboxPollIntervalMs(),
                        sched.outboxBatchSize(),
                        sched.outboxClaimLockSeconds(),
                        sched.promoteBatchSize(),
                        sched.scheduleBatchSize(),
                        sched.reconcileBatchSize(),
                        sched.reconcileStaleSeconds(),
                        1
                ),
                properties.retry(),
                properties.rateLimit()
        );

        LeaseReaperService reaperWithBatchOne = new LeaseReaperService(
                jobRepository, jobLeaseService, skewedRedis, batchOneProperties);
        reaperWithBatchOne.reapExpiredLeases();

        assertThat(jobRepository.findById(expiredClaim.jobId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(executionRepository.findById(expiredClaim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.TIMED_OUT);
        assertThat(workerRepository.findById(expiredWorker.getId()).orElseThrow().getActiveJobs()).isZero();

        assertThat(jobRepository.findById(validClaim.jobId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RUNNING);
        assertThat(workerRepository.findById(validWorker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
    }

    private Worker createWorker(String idPrefix, WorkerStatus status, int maxConcurrency) {
        Worker worker = new Worker();
        worker.setId(idPrefix + "-" + UUID.randomUUID());
        worker.setHostname("localhost");
        worker.setStatus(status);
        worker.setMaxConcurrency(maxConcurrency);
        worker.setActiveJobs(0);
        worker.setRegisteredAt(Instant.now());
        worker.setLastHeartbeatAt(Instant.now());
        return workerRepository.save(worker);
    }

    private Job createQueuedJob(int maxRetries, int retryCount, Map<String, Object> payload) {
        Job job = new Job();
        job.setCreatedBy(testUser.getId());
        job.setName("Phase 5D Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(maxRetries);
        job.setRetryCount(retryCount);
        job.setInitialBackoffMs(1000L);
        job.setBackoffMultiplier(2.0);
        job.setTimeoutMs(10_000L);
        job.setPayload(payload);
        return jobRepository.save(job);
    }

    private void expireLease(UUID jobId) {
        jdbcTemplate.update(
                "UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                jobId
        );
    }
}
