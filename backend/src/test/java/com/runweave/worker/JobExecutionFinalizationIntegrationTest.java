package com.runweave.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.artifact.Artifact;
import com.runweave.artifact.ArtifactRepository;
import com.runweave.artifact.ArtifactService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ArtifactStatus;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobLog;
import com.runweave.job.JobLogRepository;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.OutboxPublisher;
import com.runweave.worker.handler.ExecutionControl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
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
class JobExecutionFinalizationIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @TempDir
    static Path tempArtifactsDir;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("runweave.artifacts.storage-dir", () -> tempArtifactsDir.toString());
    }

    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionRunner jobExecutionRunner;
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private JobRepository jobRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobExecutionRepository jobExecutionRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private DeadLetterJobRepository deadLetterJobRepository;
    @Autowired private ArtifactRepository artifactRepository;
    @Autowired private ArtifactService artifactService;
    @Autowired private JobLogRepository jobLogRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private JobLeaseService jobLeaseService;
    @Autowired private OutboxPublisher outboxPublisher;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM artifacts");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers WHERE id LIKE 'exec-test-%'");

        testUser = new User();
        testUser.setEmail("exec-test-" + UUID.randomUUID() + "@runweave.local");
        testUser.setPasswordHash("$2a$10$hash");
        testUser.setFullName("Execution Tester");
        testUser = userRepository.save(testUser);
    }

    @Test
    void successfulExecutionPersistsResultDurationLogsAndReleasesCapacity() {
        Worker worker = createWorker("exec-test-success", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of("source", "crm", "destination", "warehouse", "recordCount", 120, "batchSize", 60),
                3, 0, 10_000L);

        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult result = jobExecutionRunner.execute(claim);

        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(result.fencedOut()).isFalse();

        Job completedJob = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(completedJob.getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(completedJob.getActiveExecutionId()).isNull();
        assertThat(completedJob.getLeaseOwner()).isNull();
        assertThat(completedJob.getLeaseToken()).isNull();
        assertThat(completedJob.getLeaseExpiresAt()).isNull();

        JobExecution exec = jobExecutionRepository.findById(claim.executionId()).orElseThrow();
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
        assertThat(exec.getFinishedAt()).isNotNull();
        assertThat(exec.getDurationMs()).isNotNull().isGreaterThanOrEqualTo(0L);
        assertThat(exec.getResultSummary()).containsEntry("recordsProcessed", 120);

        Worker updatedWorker = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(updatedWorker.getActiveJobs()).isZero();

        List<JobLog> logs = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                claim.executionId(), 0L, PageRequest.of(0, 20));
        assertThat(logs).hasSizeGreaterThanOrEqualTo(3);
    }

    @Test
    void retryableFailureSchedulesRetryAndCreatesOutboxEventAtomically() {
        Worker worker = createWorker("exec-test-retry", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of(
                        "source", "crm",
                        "destination", "warehouse",
                        "simulateFailure", true,
                        "retryable", true,
                        "failureReason", "Remote error with Authorization: Bearer secret-tok"
                ),
                3, 0, 10_000L);

        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult result = jobExecutionRunner.execute(claim);

        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);

        Job retried = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(retried.getStatus()).isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(retried.getRetryCount()).isEqualTo(1);
        assertThat(retried.getNextRunAt()).isNotNull();
        assertThat(retried.getActiveExecutionId()).isNull();
        assertThat(retried.getLeaseOwner()).isNull();
        assertThat(retried.getLeaseToken()).isNull();

        JobExecution exec = jobExecutionRepository.findById(claim.executionId()).orElseThrow();
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.FAILED);
        assertThat(exec.getErrorMessage()).doesNotContain("secret-tok").contains("[REDACTED]");

        List<OutboxEvent> outbox = outboxEventRepository.findAll();
        assertThat(outbox).hasSize(1);
        assertThat(outbox.getFirst().getAggregateId()).isEqualTo(job.getId());
        assertThat(outbox.getFirst().getEventType()).isEqualTo("JOB_ENQUEUE_DELAYED");

        assertThat(deadLetterJobRepository.findByJobIdAndReprocessedAtIsNull(job.getId())).isEmpty();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void nonRetryableAndExhaustedRetryFailuresCreateDeadLetterRecord() {
        Worker worker = createWorker("exec-test-dlq", WorkerStatus.ACTIVE, 2);

        // 1. Non-retryable (invalid payload)
        Job invalidJob = createQueuedJob(JobType.DATA_SYNC, Map.of("destination", "warehouse"), 3, 0, 10_000L);
        ClaimedJob invalidClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult invalidResult = jobExecutionRunner.execute(invalidClaim);
        assertThat(invalidResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);

        Job dlqJob1 = jobRepository.findById(invalidJob.getId()).orElseThrow();
        assertThat(dlqJob1.getStatus()).isEqualTo(JobStatus.DEAD_LETTER);
        DeadLetterJob dlq1 = deadLetterJobRepository.findByJobIdAndReprocessedAtIsNull(invalidJob.getId()).orElseThrow();
        assertThat(dlq1.getLastExecutionId()).isEqualTo(invalidClaim.executionId());
        assertThat(dlq1.getTotalAttempts()).isEqualTo(1);

        // 2. Exhausted retries (retryCount == maxRetries)
        Job exhaustedJob = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of("source", "crm", "destination", "warehouse", "simulateFailure", true, "retryable", true),
                2, 2, 10_000L);
        ClaimedJob exhaustedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult exhaustedResult = jobExecutionRunner.execute(exhaustedClaim);
        assertThat(exhaustedResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);

        assertThat(jobRepository.findById(exhaustedJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.DEAD_LETTER);
        assertThat(deadLetterJobRepository.findByJobIdAndReprocessedAtIsNull(exhaustedJob.getId())).isPresent();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void deadlineExpiryProducesTimedOutAndFollowsRetryPolicy() {
        Worker worker = createWorker("exec-test-timeout", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of("source", "crm", "destination", "warehouse", "recordCount", 200, "batchSize", 100,
                        "simulateStepDelayMs", 50),
                2, 0, 10_000L);

        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        // Parent control with already-near deadline triggers DEADLINE_EXCEEDED deterministically
        ExecutionControl parentExpired = ExecutionControl.withDeadlineNanos(System.nanoTime() + 10_000_000L);
        FinalizationResult result = jobExecutionRunner.execute(claim, parentExpired);

        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED);

        JobExecution exec = jobExecutionRepository.findById(claim.executionId()).orElseThrow();
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.TIMED_OUT);
        assertThat(jobRepository.findById(job.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void wrongExecutionWorkerEpochTokenOrExpiredLeaseIsFencedOutWithoutMutatingState() {
        Worker worker = createWorker("exec-test-fence", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(JobType.DATA_SYNC, Map.of("source", "a", "destination", "b"), 3, 0, 10_000L);
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        ClaimedJob wrongExec = new ClaimedJob(claim.jobId(), UUID.randomUUID(), claim.workerId(),
                claim.jobType(), claim.payload(), claim.attemptNumber(), claim.leaseEpoch(),
                claim.leaseToken(), claim.leaseExpiresAt(), claim.timeoutMs());
        ClaimedJob wrongWorker = new ClaimedJob(claim.jobId(), claim.executionId(), "exec-test-other",
                claim.jobType(), claim.payload(), claim.attemptNumber(), claim.leaseEpoch(),
                claim.leaseToken(), claim.leaseExpiresAt(), claim.timeoutMs());
        ClaimedJob wrongEpoch = new ClaimedJob(claim.jobId(), claim.executionId(), claim.workerId(),
                claim.jobType(), claim.payload(), claim.attemptNumber(), claim.leaseEpoch() + 1,
                claim.leaseToken(), claim.leaseExpiresAt(), claim.timeoutMs());
        ClaimedJob wrongToken = new ClaimedJob(claim.jobId(), claim.executionId(), claim.workerId(),
                claim.jobType(), claim.payload(), claim.attemptNumber(), claim.leaseEpoch(),
                UUID.randomUUID(), claim.leaseExpiresAt(), claim.timeoutMs());

        assertThat(finalizer.finalizeSuccess(wrongExec, Map.of()).fencedOut()).isTrue();
        assertThat(finalizer.finalizeSuccess(wrongWorker, Map.of()).fencedOut()).isTrue();
        assertThat(finalizer.finalizeSuccess(wrongEpoch, Map.of()).fencedOut()).isTrue();
        assertThat(finalizer.finalizeSuccess(wrongToken, Map.of()).fencedOut()).isTrue();

        // Force lease expiration in DB -> valid claim is now stale/fenced out
        jdbcTemplate.update("UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                job.getId());
        assertThat(finalizer.finalizeSuccess(claim, Map.of()).fencedOut()).isTrue();

        assertThat(jobRepository.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(jobExecutionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
    }

    @Test
    void concurrentFinalizationAttemptsDecrementWorkerCapacityExactlyOnce() throws Exception {
        Worker worker = createWorker("exec-test-race", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(JobType.DATA_SYNC, Map.of("source", "a", "destination", "b"), 3, 0, 10_000L);
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        FinalizationResult r1;
        FinalizationResult r2;

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<FinalizationResult> f1 = pool.submit(() -> {
                ready.countDown();
                start.await();
                return finalizer.finalizeSuccess(claim, Map.of("winner", 1));
            });
            Future<FinalizationResult> f2 = pool.submit(() -> {
                ready.countDown();
                start.await();
                return finalizer.finalizeFailure(claim, "concurrent failure", true, false);
            });
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            r1 = f1.get(10, TimeUnit.SECONDS);
            r2 = f2.get(10, TimeUnit.SECONDS);
        }

        long wonCount = List.of(r1, r2).stream().filter(r -> !r.fencedOut()).count();
        long fencedCount = List.of(r1, r2).stream().filter(FinalizationResult::fencedOut).count();
        assertThat(wonCount).isEqualTo(1);
        assertThat(fencedCount).isEqualTo(1);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
        assertThat(jobRepository.findById(job.getId()).orElseThrow().getStatus())
                .isIn(JobStatus.COMPLETED, JobStatus.RETRY_SCHEDULED);
    }

    @Test
    void drainingWorkerCanFinalizeExistingWorkAndCapacityFailureRollsBackAllChanges() {
        Worker worker = createWorker("exec-test-drain", WorkerStatus.ACTIVE, 2);
        Job job1 = createQueuedJob(JobType.DATA_SYNC, Map.of("source", "a", "destination", "b"), 3, 0, 10_000L);
        ClaimedJob claim1 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        // Transition worker to DRAINING while execution is in-flight
        jdbcTemplate.update("UPDATE workers SET status = 'DRAINING' WHERE id = ?", worker.getId());
        FinalizationResult drainedResult = jobExecutionRunner.execute(claim1);
        assertThat(drainedResult.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();

        // Rollback atomicity when worker capacity release fails
        jdbcTemplate.update("UPDATE workers SET status = 'ACTIVE' WHERE id = ?", worker.getId());
        Job job2 = createQueuedJob(JobType.DATA_SYNC, Map.of("source", "a", "destination", "b"), 3, 0, 10_000L);
        ClaimedJob claim2 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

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

        JobExecutionFinalizer failingFinalizer = new JobExecutionFinalizer(
                jobRepository, failingWorkerRepo, jobExecutionRepository,
                jobLeaseService, outboxPublisher, deadLetterJobRepository,
                artifactRepository, objectMapper, transactionManager);

        assertThatThrownBy(() -> failingFinalizer.finalizeFailure(claim2, "boom", true, false))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(jobRepository.findById(job2.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(jobExecutionRepository.findById(claim2.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(outboxEventRepository.findAll()).isEmpty();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
    }

    @Test
    void rejectsExecutionInsideActiveOuterTransactionBeforeInvokingHandler() {
        Worker worker = createWorker("exec-test-outer-tx", WorkerStatus.ACTIVE, 2);
        Job job = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of("source", "crm", "destination", "warehouse"),
                3, 0, 10_000L);
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        TransactionTemplate outerTx = new TransactionTemplate(transactionManager);
        outerTx.executeWithoutResult(status ->
                assertThatThrownBy(() -> jobExecutionRunner.execute(claim))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("active database transaction")
        );

        assertThat(jobRepository.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(jobExecutionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                claim.executionId(), 0L, PageRequest.of(0, 10))).isEmpty();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
    }

    @Test
    void reportGenerationRequiresExactlyOneStagedArtifactToCompleteAndDoesNotAffectDataSync() {
        Worker worker = createWorker("exec-test-report-inv", WorkerStatus.ACTIVE, 3);

        // 1. REPORT_GENERATION without any staged artifact must roll back and remain RUNNING
        Job missingArtifactJob = createQueuedJob(
                JobType.REPORT_GENERATION,
                Map.of("reportType", "Daily Audit", "format", "CSV"),
                3, 0, 10_000L);
        ClaimedJob missingClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        assertThatThrownBy(() -> finalizer.finalizeSuccess(missingClaim, Map.of("reportType", "Daily Audit")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected exactly 1 staged artifact");

        Job stillRunningJob = jobRepository.findById(missingArtifactJob.getId()).orElseThrow();
        assertThat(stillRunningJob.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(stillRunningJob.getActiveExecutionId()).isEqualTo(missingClaim.executionId());
        assertThat(stillRunningJob.getLeaseOwner()).isEqualTo(worker.getId());

        JobExecution stillRunningExec = jobExecutionRepository.findById(missingClaim.executionId()).orElseThrow();
        assertThat(stillRunningExec.getStatus()).isEqualTo(ExecutionStatus.RUNNING);
        assertThat(stillRunningExec.getResultSummary()).isNull();
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);

        // 2. Non-unit promotion count (e.g., 2) must also roll back REPORT_GENERATION finalization
        ArtifactRepository unexpectedMultiCountRepo = (ArtifactRepository) Proxy.newProxyInstance(
                ArtifactRepository.class.getClassLoader(),
                new Class<?>[]{ArtifactRepository.class},
                (proxy, method, args) -> {
                    if ("promoteStagedToReady".equals(method.getName())) {
                        return 2;
                    }
                    try {
                        return method.invoke(artifactRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );
        JobExecutionFinalizer strictCountFinalizer = new JobExecutionFinalizer(
                jobRepository, workerRepository, jobExecutionRepository,
                jobLeaseService, outboxPublisher, deadLetterJobRepository,
                unexpectedMultiCountRepo, objectMapper, transactionManager);
        assertThatThrownBy(() -> strictCountFinalizer.finalizeSuccess(missingClaim, Map.of("reportType", "Daily Audit")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected exactly 1 staged artifact");
        assertThat(jobRepository.findById(missingArtifactJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RUNNING);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);

        // 3. Stage artifact, attempt fenced-out finalization (remains STAGED), then finalize validly (becomes READY)
        Artifact staged = artifactService.stageArtifact(
                missingArtifactJob.getId(), missingClaim.executionId(),
                "daily-audit.csv", "text/csv", "CSV",
                "header\nrow\n".getBytes(StandardCharsets.UTF_8));
        assertThat(staged.getStatus()).isEqualTo(ArtifactStatus.STAGED);

        ClaimedJob staleEpochClaim = new ClaimedJob(
                missingClaim.jobId(), missingClaim.executionId(), missingClaim.workerId(),
                missingClaim.jobType(), missingClaim.payload(), missingClaim.attemptNumber(),
                missingClaim.leaseEpoch() + 1, missingClaim.leaseToken(),
                missingClaim.leaseExpiresAt(), missingClaim.timeoutMs());
        assertThat(finalizer.finalizeSuccess(staleEpochClaim, Map.of("artifactId", staged.getId().toString()))
                .fencedOut()).isTrue();
        assertThat(artifactRepository.findById(staged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.STAGED);
        assertThat(jobRepository.findById(missingArtifactJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RUNNING);

        FinalizationResult completed = finalizer.finalizeSuccess(
                missingClaim, Map.of("artifactId", staged.getId().toString()));
        assertThat(completed.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(artifactRepository.findById(staged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.READY);
        assertThat(jobRepository.findById(missingArtifactJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.COMPLETED);
        assertThat(jobExecutionRepository.findById(missingClaim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.SUCCEEDED);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();

        // 4. Existing DATA_SYNC finalization still completes with 0 artifacts
        Job syncJob = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of("source", "crm", "destination", "warehouse"),
                3, 0, 10_000L);
        ClaimedJob syncClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult syncResult = finalizer.finalizeSuccess(syncClaim, Map.of("recordsProcessed", 250));
        assertThat(syncResult.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        assertThat(artifactRepository.findByExecutionId(syncClaim.executionId())).isEmpty();
        assertThat(jobRepository.findById(syncJob.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();
    }

    @Test
    void dataSyncTimeoutInterruptsBlockingHandlerRecordsTimedOutAndPreservesFencing() {
        Worker worker = createWorker("exec-test-timeout", WorkerStatus.ACTIVE, 2);
        Job timeoutJob = createQueuedJob(
                JobType.DATA_SYNC,
                Map.of(
                        "source", "crm",
                        "destination", "warehouse",
                        "recordCount", 200,
                        "batchSize", 100,
                        "simulateStepDelayMs", 3000
                ),
                3, 0, 120L);

        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult result = jobExecutionRunner.execute(claim);
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.TIMED_OUT_RETRY_SCHEDULED);

        Job updatedJob = jobRepository.findById(timeoutJob.getId()).orElseThrow();
        assertThat(updatedJob.getStatus()).isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(updatedJob.getRetryCount()).isEqualTo(1);

        JobExecution exec = jobExecutionRepository.findById(claim.executionId()).orElseThrow();
        assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.TIMED_OUT);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isZero();

        // Stale finalization on already-finalized execution must be fenced out
        assertThat(finalizer.finalizeSuccess(claim, Map.of("recordsProcessed", 200)).fencedOut()).isTrue();
    }

    @Test
    @SuppressWarnings("unchecked")
    void deadLetterPersistsRedactedSnapshotForNestedCredentialsTokensAndHeaders() {
        Worker worker = createWorker("exec-test-dlq-redact", WorkerStatus.ACTIVE, 2);
        Map<String, Object> sensitivePayload = Map.of(
                "source", "orders-db",
                "destination", "analytics-warehouse",
                "credentials", Map.of("username", "svc-orders", "password", "super-secret-db-pass"),
                "headers", Map.of(
                        "Authorization", "Bearer top-secret-bearer",
                        "X-Api-Key", "api-key-999",
                        "Cookie", "sid=cookie-secret",
                        "X-Correlation-Id", "corr-123"
                ),
                "nested", List.of(Map.of("refreshToken", "rt-hidden-xyz", "region", "eu-west-1")),
                "simulateFailure", true,
                "retryable", false,
                "failureReason", "Failed with Bearer leak-in-msg and ?access_token=qsecret"
        );
        Job secretJob = createQueuedJob(JobType.DATA_SYNC, sensitivePayload, 3, 0, 10_000L);
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult result = jobExecutionRunner.execute(claim);
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);

        DeadLetterJob dlq = deadLetterJobRepository.findByJobIdAndReprocessedAtIsNull(secretJob.getId()).orElseThrow();
        String serializedSnapshot = dlq.getJobSnapshot().toString();
        assertThat(serializedSnapshot)
                .doesNotContain("super-secret-db-pass")
                .doesNotContain("top-secret-bearer")
                .doesNotContain("api-key-999")
                .doesNotContain("cookie-secret")
                .doesNotContain("rt-hidden-xyz")
                .contains("orders-db")
                .contains("corr-123")
                .contains("eu-west-1");
        assertThat(dlq.getFailureReason())
                .doesNotContain("leak-in-msg")
                .doesNotContain("qsecret");

        Map<String, Object> persistedPayload = (Map<String, Object>) dlq.getJobSnapshot().get("payload");
        assertThat(persistedPayload.get("credentials")).isEqualTo("[REDACTED]");
        Map<String, Object> persistedHeaders = (Map<String, Object>) persistedPayload.get("headers");
        assertThat(persistedHeaders)
                .containsEntry("Authorization", "[REDACTED]")
                .containsEntry("X-Api-Key", "[REDACTED]")
                .containsEntry("Cookie", "[REDACTED]")
                .containsEntry("X-Correlation-Id", "corr-123");
    }

    private Worker createWorker(String id, WorkerStatus status, int maxConcurrency) {
        Worker w = new Worker();
        w.setId(id);
        w.setHostname("localhost");
        w.setStatus(status);
        w.setMaxConcurrency(maxConcurrency);
        w.setActiveJobs(0);
        return workerRepository.save(w);
    }

    private Job createQueuedJob(JobType type, Map<String, Object> payload, int maxRetries, int retryCount, long timeoutMs) {
        Job job = new Job();
        job.setCreatedBy(testUser.getId());
        job.setName("exec-test-job-" + UUID.randomUUID());
        job.setJobType(type);
        job.setPayload(payload);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setMaxRetries(maxRetries);
        job.setRetryCount(retryCount);
        job.setTimeoutMs(timeoutMs);
        return jobRepository.save(job);
    }
}
