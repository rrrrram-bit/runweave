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
import com.runweave.job.Job;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobRepository;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.worker.max-concurrency=3",
        "runweave.worker.poll-interval-ms=20",
        "runweave.worker.poll-initial-delay-ms=0",
        "runweave.worker.shutdown-grace-period-ms=3000",
        "runweave.worker.shutdown-cleanup-timeout-ms=1000",
        "runweave.worker.heartbeat-initial-delay-ms=600000"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class WorkerPollerAndShutdownIntegrationTest {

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

    @Autowired private WorkerRegistrationService registrationService;
    @Autowired private WorkerPoller workerPoller;
    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private JobLogService jobLogService;
    @Autowired private JobLeaseRenewalManager leaseRenewalManager;
    @Autowired private JobLeaseService jobLeaseService;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private RunWeaveProperties properties;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;

    @BeforeEach
    void cleanJobsAndResetWorker() {
        workerPoller.stop();
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM users");
        jdbcTemplate.update("UPDATE workers SET status = 'ACTIVE', active_jobs = 0 WHERE id = ?",
                registrationService.getWorkerId());
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();

        User u = new User();
        u.setEmail("poller-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Poller Tester");
        u.setRole(Role.USER);
        testUser = userRepository.save(u);
    }

    @Test
    void lifecyclePhaseOrdersRegistrationBeforePollerAndDrainsQueuedJobsWithBoundedConcurrency() throws Exception {
        assertThat(WorkerRegistrationService.LIFECYCLE_PHASE).isLessThan(WorkerPoller.LIFECYCLE_PHASE);
        assertThat(registrationService.isRegistered()).isTrue();

        for (int i = 0; i < 8; i++) {
            createQueuedJob(Map.of("source", "crm-" + i, "destination", "warehouse", "recordCount", 10, "batchSize", 5));
        }

        workerPoller.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline) {
                long completed = jobRepository.findAll().stream()
                        .filter(j -> j.getStatus() == JobStatus.COMPLETED)
                        .count();
                if (completed == 8) {
                    break;
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            }
            assertThat(jobRepository.findAll()).hasSize(8)
                    .allSatisfy(j -> assertThat(j.getStatus()).isEqualTo(JobStatus.COMPLETED));
        } finally {
            workerPoller.stop();
        }

        Worker worker = workerRepository.findById(registrationService.getWorkerId()).orElseThrow();
        assertThat(worker.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        assertThat(worker.getActiveJobs()).isZero();
    }

    @Test
    void drainingPreventsNewDatabaseClaimsAndPreservesDrainingWhenUncooperativeJobRemains() throws Exception {
        CountDownLatch handlerStarted = new CountDownLatch(1);
        CountDownLatch releaseUncooperative = new CountDownLatch(1);
        AtomicInteger concurrent = new AtomicInteger(0);

        JobHandler uncooperativeHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                concurrent.incrementAndGet();
                handlerStarted.countDown();
                while (releaseUncooperative.getCount() > 0) {
                    try {
                        releaseUncooperative.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        // Intentionally uncooperative: ignore interrupts until test releases latch
                    }
                }
                concurrent.decrementAndGet();
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };

        JobExecutionRunner customRunner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(uncooperativeHandler)),
                finalizer,
                jobLogService,
                leaseRenewalManager);

        RunWeaveProperties shortShutdownProps = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(3, 20, 10_000, 30, 15_000, 60_000, 80, 80),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );
        WorkerPoller customPoller = new WorkerPoller(
                registrationService, jobClaimService, customRunner, shortShutdownProps);

        Job runningJob = createQueuedJob(Map.of("source", "a", "destination", "b"));
        customPoller.start();
        try {
            assertThat(handlerStarted.await(5, TimeUnit.SECONDS)).isTrue();

            // Stop poller: grace (80ms) + cleanup (80ms) expire while handler is still blocked
            customPoller.stop();

            Worker afterPollerStop = workerRepository.findById(registrationService.getWorkerId()).orElseThrow();
            assertThat(afterPollerStop.getStatus()).isEqualTo(WorkerStatus.DRAINING);
            assertThat(afterPollerStop.getActiveJobs()).isEqualTo(1);

            // Claim attempted while DRAINING must be rejected
            createQueuedJob(Map.of("source", "c", "destination", "d"));
            assertThat(jobClaimService.tryClaimNext(registrationService.getWorkerId())).isEmpty();

            // Registration stop must ALSO preserve DRAINING while active_jobs > 0
            registrationService.markDraining();
            assertThat(registrationService.markOfflineIfIdle()).isFalse();
            assertThat(workerRepository.findById(registrationService.getWorkerId()).orElseThrow().getStatus())
                    .isEqualTo(WorkerStatus.DRAINING);

            // While handler remains blocked, expire lease and reclaim -> active_jobs resets to 0 while DRAINING holds
            jdbcTemplate.update(
                    "UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                    runningJob.getId());
            var activeExec = executionRepository.findByJobIdOrderByAttemptNumberDesc(runningJob.getId()).get(0);
            JobLeaseService.ReclaimResult reclaimed = jobLeaseService.tryReclaimExpiredLease(
                    runningJob.getId(), activeExec.getId(), activeExec.getLeaseEpoch());
            assertThat(reclaimed.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);

            // Unblock handler -> stale finalization is fenced out and poller completes deferred OFFLINE cleanup
            releaseUncooperative.countDown();
            awaitDeferredPollerShutdown(customPoller, registrationService.getWorkerId(), 5);

            assertThat(concurrent.get()).isZero();
            assertThat(customPoller.isResourcesCleanedUp()).isTrue();
            assertThat(customPoller.activeExecutionCount()).isZero();
            assertThat(customPoller.inFlightClaimCount()).isZero();
            Worker finalWorker = workerRepository.findById(registrationService.getWorkerId()).orElseThrow();
            assertThat(finalWorker.getActiveJobs()).isZero();
            assertThat(finalWorker.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        } finally {
            releaseUncooperative.countDown();
            customPoller.stop();
            if (customPoller.workerControl() != null
                    || customPoller.activeExecutionCount() > 0
                    || customPoller.inFlightClaimCount() > 0) {
                awaitDeferredPollerShutdown(customPoller, registrationService.getWorkerId(), 5);
            }
        }
    }

    private void awaitDeferredPollerShutdown(WorkerPoller poller, String workerId, long timeoutSeconds) {
        long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < waitDeadline) {
            if (poller.isResourcesCleanedUp()
                    && poller.activeExecutionCount() == 0
                    && poller.inFlightClaimCount() == 0) {
                Worker worker = workerRepository.findById(workerId).orElse(null);
                if (worker != null && worker.getStatus() == WorkerStatus.OFFLINE && worker.getActiveJobs() == 0) {
                    return;
                }
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
    }

    @Test
    void drainingWinsBeforeCapacityReservationLeavesJobQueuedAndReleasesLocalPermit() {
        Job queuedJob = createQueuedJob(Map.of("source", "a", "destination", "b"));
        registrationService.markDraining();

        assertThat(workerRepository.findById(registrationService.getWorkerId()).orElseThrow().getStatus())
                .isEqualTo(WorkerStatus.DRAINING);

        // 1. Direct claim attempt while DRAINING returns empty and creates no execution
        assertThat(jobClaimService.tryClaimNext(registrationService.getWorkerId())).isEmpty();

        // 2. Poller cycle with DRAINING worker releases local semaphore permit and leaves job untouched
        WorkerPoller manualPoller = new WorkerPoller(
                registrationService,
                jobClaimService,
                new JobExecutionRunner(
                        new JobHandlerRegistry(List.of()), finalizer, jobLogService, leaseRenewalManager),
                properties);
        assertThat(manualPoller.availableCapacityPermits()).isEqualTo(properties.worker().maxConcurrency());
        manualPoller.pollOnce();

        assertThat(manualPoller.availableCapacityPermits()).isEqualTo(properties.worker().maxConcurrency());
        assertThat(executionRepository.findByJobIdOrderByAttemptNumberDesc(queuedJob.getId())).isEmpty();
        assertThat(jobRepository.findById(queuedJob.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(workerRepository.findById(registrationService.getWorkerId()).orElseThrow().getActiveJobs()).isZero();
    }

    private Job createQueuedJob(Map<String, Object> payload) {
        Job job = new Job();
        job.setCreatedBy(testUser.getId());
        job.setName("Poller Integration Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(3);
        job.setRetryCount(0);
        job.setInitialBackoffMs(1000L);
        job.setBackoffMultiplier(2.0);
        job.setTimeoutMs(10_000L);
        job.setPayload(payload);
        return jobRepository.save(job);
    }
}
