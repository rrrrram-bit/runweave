package com.runweave.worker;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class JobClaimIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
    }

    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobRepository jobRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobExecutionRepository jobExecutionRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private RunWeaveProperties properties;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;
    private TransactionTemplate tx;

    @BeforeEach
    void setUp() {
        tx = new TransactionTemplate(transactionManager);
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers WHERE id LIKE 'claim-test-%'");

        testUser = new User();
        testUser.setEmail("claim-test-" + UUID.randomUUID() + "@runweave.local");
        testUser.setPasswordHash("$2a$10$hash");
        testUser.setFullName("Claim Tester");
        testUser = userRepository.save(testUser);
    }

    @Test
    void claimsQueuedJobCreatesRunningExecutionAndIncrementsActiveJobs() {
        Worker worker = createWorker("claim-test-w1", WorkerStatus.ACTIVE, 3, 0);
        Job low = createQueuedJob("low", JobPriority.LOW, 0L);
        Job critical = createQueuedJob("critical", JobPriority.CRITICAL, 0L);

        Optional<ClaimedJob> claimedOpt = jobClaimService.tryClaimNext(worker.getId());
        assertThat(claimedOpt).isPresent();
        ClaimedJob claimed = claimedOpt.get();

        assertThat(claimed.jobId()).isEqualTo(critical.getId());
        assertThat(claimed.workerId()).isEqualTo(worker.getId());
        assertThat(claimed.jobType()).isEqualTo(JobType.DATA_SYNC);
        assertThat(claimed.attemptNumber()).isEqualTo(1);
        assertThat(claimed.leaseEpoch()).isEqualTo(1L);
        assertThat(claimed.leaseToken()).isNotNull();
        assertThat(claimed.leaseExpiresAt()).isAfter(Instant.now());
        assertThat(claimed.timeoutMs()).isEqualTo(critical.getTimeoutMs());
        assertThatThrownBy(() -> claimed.payload().put("extra", "nope"))
                .isInstanceOf(UnsupportedOperationException.class);

        Job updatedJob = jobRepository.findById(critical.getId()).orElseThrow();
        assertThat(updatedJob.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(updatedJob.getActiveExecutionId()).isEqualTo(claimed.executionId());
        assertThat(updatedJob.getLeaseOwner()).isEqualTo(worker.getId());
        assertThat(updatedJob.getLeaseEpoch()).isEqualTo(1L);

        Job untouchedLow = jobRepository.findById(low.getId()).orElseThrow();
        assertThat(untouchedLow.getStatus()).isEqualTo(JobStatus.QUEUED);

        List<JobExecution> executions = jobExecutionRepository.findByJobIdOrderByAttemptNumberDesc(critical.getId());
        assertThat(executions).hasSize(1);
        JobExecution exec = executions.getFirst();
        assertThat(exec.getId()).isEqualTo(claimed.executionId());
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.RUNNING);
        assertThat(exec.getWorkerId()).isEqualTo(worker.getId());
        assertThat(exec.getLeaseEpoch()).isEqualTo(1L);
        assertThat(exec.getLeaseToken()).isEqualTo(claimed.leaseToken());

        Worker updatedWorker = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(updatedWorker.getActiveJobs()).isEqualTo(1);
    }

    @Test
    void workerAtCapacityDrainingOrOfflineCannotClaim() {
        Job job = createQueuedJob("queued-job", JobPriority.NORMAL, 0L);

        Worker fullWorker = createWorker("claim-test-full", WorkerStatus.ACTIVE, 2, 2);
        Worker drainingWorker = createWorker("claim-test-draining", WorkerStatus.DRAINING, 4, 0);
        Worker offlineWorker = createWorker("claim-test-offline", WorkerStatus.OFFLINE, 4, 0);

        assertThat(jobClaimService.tryClaimNext(fullWorker.getId())).isEmpty();
        assertThat(jobClaimService.tryClaimNext(drainingWorker.getId())).isEmpty();
        assertThat(jobClaimService.tryClaimNext(offlineWorker.getId())).isEmpty();

        Job stillQueued = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(stillQueued.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(stillQueued.getActiveExecutionId()).isNull();
        assertThat(workerRepository.findById(fullWorker.getId()).orElseThrow().getActiveJobs()).isEqualTo(2);
    }

    @Test
    void twoWorkersRacingForOneJobOnlyOneSucceeds() throws Exception {
        Worker w1 = createWorker("claim-test-race-1", WorkerStatus.ACTIVE, 2, 0);
        Worker w2 = createWorker("claim-test-race-2", WorkerStatus.ACTIVE, 2, 0);
        Job job = createQueuedJob("race-job", JobPriority.HIGH, 0L);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Optional<ClaimedJob>> results = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<Optional<ClaimedJob>> f1 = pool.submit(() -> {
                ready.countDown();
                start.await();
                return jobClaimService.tryClaimNext(w1.getId());
            });
            Future<Optional<ClaimedJob>> f2 = pool.submit(() -> {
                ready.countDown();
                start.await();
                return jobClaimService.tryClaimNext(w2.getId());
            });

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            results.add(f1.get(10, TimeUnit.SECONDS));
            results.add(f2.get(10, TimeUnit.SECONDS));
        }

        long claimedCount = results.stream().filter(Optional::isPresent).count();
        assertThat(claimedCount).isEqualTo(1);
        assertThat(jobExecutionRepository.findByJobIdOrderByAttemptNumberDesc(job.getId())).hasSize(1);
    }

    @Test
    void twentyConcurrentClaimsAgainstSingleWorkerRespectMaxConcurrencyThree() throws Exception {
        Worker worker = createWorker("claim-test-cap3", WorkerStatus.ACTIVE, 3, 0);
        for (int i = 0; i < 10; i++) {
            createQueuedJob("batch-job-" + i, JobPriority.NORMAL, 0L);
        }

        int threads = 20;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Optional<ClaimedJob>>> futures = new ArrayList<>(threads);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return jobClaimService.tryClaimNext(worker.getId());
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int claimedCount = 0;
            for (Future<Optional<ClaimedJob>> f : futures) {
                if (f.get(15, TimeUnit.SECONDS).isPresent()) {
                    claimedCount++;
                }
            }
            assertThat(claimedCount).isEqualTo(3);
        }

        Worker updatedWorker = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(updatedWorker.getActiveJobs()).isEqualTo(3);

        Integer runningExecutions = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM job_executions WHERE worker_id = ? AND status = 'RUNNING'",
                Integer.class, worker.getId());
        assertThat(runningExecutions).isEqualTo(3);
    }

    @Test
    void lockedCandidateJobIsSkippedViaSkipLocked() throws Exception {
        Worker worker = createWorker("claim-test-skip", WorkerStatus.ACTIVE, 2, 0);
        Job high = createQueuedJob("locked-high", JobPriority.CRITICAL, 0L);
        Job normal = createQueuedJob("available-normal", JobPriority.NORMAL, 0L);

        CountDownLatch lockedHigh = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> locker = pool.submit(() -> tx.executeWithoutResult(status -> {
                assertThat(jobRepository.lockForClaim(high.getId())).isPresent();
                lockedHigh.countDown();
                try {
                    assertThat(releaseLock.await(10, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));

            assertThat(lockedHigh.await(5, TimeUnit.SECONDS)).isTrue();
            Optional<ClaimedJob> claimed = jobClaimService.tryClaimNext(worker.getId());
            releaseLock.countDown();
            locker.get(10, TimeUnit.SECONDS);

            assertThat(claimed).isPresent();
            assertThat(claimed.get().jobId()).isEqualTo(normal.getId());
            assertThat(jobRepository.findById(high.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.QUEUED);
        }
    }

    @Test
    void failedExecutionInsertRollsBackJobStateAndWorkerCapacity() {
        Worker worker = createWorker("claim-test-rollback", WorkerStatus.ACTIVE, 2, 0);
        Job job = createQueuedJob("rollback-job", JobPriority.NORMAL, 0L);

        JobExecutionRepository failingExecRepo = (JobExecutionRepository) Proxy.newProxyInstance(
                JobExecutionRepository.class.getClassLoader(),
                new Class<?>[]{JobExecutionRepository.class},
                (proxy, method, args) -> {
                    if ("saveAndFlush".equals(method.getName())) {
                        throw new DataIntegrityViolationException("Simulated execution insert failure");
                    }
                    try {
                        return method.invoke(jobExecutionRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );

        JobClaimService failingClaimService = new JobClaimService(
                jobRepository, workerRepository, failingExecRepo, properties, transactionManager);

        assertThatThrownBy(() -> failingClaimService.tryClaimNext(worker.getId()))
                .isInstanceOf(DataIntegrityViolationException.class);

        Job rolledBackJob = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(rolledBackJob.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(rolledBackJob.getActiveExecutionId()).isNull();
        assertThat(rolledBackJob.getLeaseOwner()).isNull();
        assertThat(rolledBackJob.getLeaseEpoch()).isZero();
        assertThat(rolledBackJob.getLeaseToken()).isNull();
        assertThat(rolledBackJob.getLeaseExpiresAt()).isNull();

        Worker rolledBackWorker = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(rolledBackWorker.getActiveJobs()).isZero();
        assertThat(jobExecutionRepository.findByJobIdOrderByAttemptNumberDesc(job.getId())).isEmpty();
    }

    @Test
    void attemptNumberAndLeaseEpochIncrementOnSubsequentClaimAfterRetryFixture() {
        Worker prevWorker = createWorker("claim-test-prev", WorkerStatus.ACTIVE, 2, 0);
        Worker nextWorker = createWorker("claim-test-next", WorkerStatus.ACTIVE, 2, 0);
        Job job = createQueuedJob("retry-job", JobPriority.NORMAL, 2L);

        JobExecution priorExecution = new JobExecution();
        priorExecution.setId(UUID.randomUUID());
        priorExecution.setJobId(job.getId());
        priorExecution.setWorkerId(prevWorker.getId());
        priorExecution.setLeaseEpoch(2L);
        priorExecution.setAttemptNumber(1);
        priorExecution.setStatus(ExecutionStatus.FAILED);
        priorExecution.setFinishedAt(Instant.now());
        jobExecutionRepository.saveAndFlush(priorExecution);

        ClaimedJob claimed = jobClaimService.tryClaimNext(nextWorker.getId()).orElseThrow();
        assertThat(claimed.attemptNumber()).isEqualTo(2);
        assertThat(claimed.leaseEpoch()).isEqualTo(3L);

        Job updated = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(updated.getLeaseEpoch()).isEqualTo(3L);
    }

    private Worker createWorker(String id, WorkerStatus status, int maxConcurrency, int activeJobs) {
        Worker w = new Worker();
        w.setId(id);
        w.setHostname("localhost");
        w.setStatus(status);
        w.setMaxConcurrency(maxConcurrency);
        w.setActiveJobs(activeJobs);
        return workerRepository.save(w);
    }

    private Job createQueuedJob(String name, JobPriority priority, long leaseEpoch) {
        Job job = new Job();
        job.setCreatedBy(testUser.getId());
        job.setName(name);
        job.setJobType(JobType.DATA_SYNC);
        job.setPayload(Map.of("source", "src", "destination", "dst", "nested", Map.of("k", "v")));
        job.setPriority(priority);
        job.setStatus(JobStatus.QUEUED);
        job.setLeaseEpoch(leaseEpoch);
        return jobRepository.save(job);
    }
}
