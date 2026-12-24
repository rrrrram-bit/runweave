package com.runweave.worker;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.LogLevel;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLog;
import com.runweave.job.JobLogRepository;
import com.runweave.job.JobRepository;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.domain.PageRequest;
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

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class JobLogAndHandlerIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @TempDir
    static Path tempArtifactsDir;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("runweave.artifacts.storage-dir", () -> tempArtifactsDir.toString());
    }

    @Autowired private JobHandlerRegistry handlerRegistry;
    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionRunner jobExecutionRunner;
    @Autowired private JobLogService jobLogService;
    @Autowired private JobLogRepository jobLogRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobExecutionRepository jobExecutionRepository;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private PlatformTransactionManager transactionManager;

    private User testUser;
    private UUID executionId;
    private UUID jobId;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM artifacts");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");

        User user = new User();
        user.setEmail("worker-handler-" + UUID.randomUUID() + "@test.local");
        user.setPasswordHash("$2a$10$hash");
        user.setFullName("Handler Tester");
        user = userRepository.save(user);
        this.testUser = user;

        Worker worker = new Worker();
        worker.setId("worker-handler-test-" + UUID.randomUUID());
        worker.setHostname("localhost");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(4);
        worker.setActiveJobs(0);
        workerRepository.save(worker);

        Job job = new Job();
        job.setCreatedBy(user.getId());
        job.setName("handler-integration-job");
        job.setJobType(JobType.DATA_SYNC);
        job.setStatus(JobStatus.RUNNING);
        job = jobRepository.save(job);
        this.jobId = job.getId();

        JobExecution execution = new JobExecution();
        execution.setId(UUID.randomUUID());
        execution.setJobId(job.getId());
        execution.setWorkerId(worker.getId());
        execution.setLeaseEpoch(1);
        execution.setAttemptNumber(1);
        execution.setStatus(ExecutionStatus.RUNNING);
        jobExecutionRepository.save(execution);
        this.executionId = execution.getId();
    }

    @Test
    void persistsRedactedLogsAcrossLevelsInPostgres() {
        Instant t1 = Instant.parse("2026-12-08T10:00:00Z");
        jobLogService.log(
                executionId,
                LogLevel.DEBUG,
                "Connecting to https://service.local/sync?token=raw-token-123 with Bearer jwt-abc-123",
                Map.of(
                        "password", "my-db-pass",
                        "authorization", "Bearer raw-auth",
                        "endpoint", "https://service.local/sync?api_key=secret99",
                        "batchSize", 50
                ),
                t1
        );
        jobLogService.warn(executionId, "Retrying after password=inline-secret");

        List<JobLog> logs = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                executionId, 0L, PageRequest.of(0, 10));

        assertThat(logs).hasSize(2);

        JobLog first = logs.get(0);
        assertThat(first.getLevel()).isEqualTo(LogLevel.DEBUG);
        assertThat(first.getLoggedAt()).isEqualTo(t1);
        assertThat(first.getMessage()).doesNotContain("raw-token-123").doesNotContain("jwt-abc-123").contains("[REDACTED]");
        assertThat(first.getMetadata())
                .containsEntry("password", "[REDACTED]")
                .containsEntry("authorization", "[REDACTED]")
                .containsEntry("batchSize", 50);
        assertThat(first.getMetadata().get("endpoint").toString())
                .doesNotContain("secret99")
                .contains("[REDACTED]");

        JobLog second = logs.get(1);
        assertThat(second.getLevel()).isEqualTo(LogLevel.WARN);
        assertThat(second.getMessage()).doesNotContain("inline-secret").contains("[REDACTED]");
    }

    @Test
    void executesRegisteredHandlersAndPersistsExecutionLogs() throws Exception {
        JobHandler dataSync = handlerRegistry.getHandler(JobType.DATA_SYNC);
        JobExecutionResult syncResult = dataSync.execute(new JobExecutionContext(
                jobId,
                executionId,
                1,
                Map.of("source", "orders", "destination", "analytics", "recordCount", 150, "batchSize", 75)
        ));

        assertThat(syncResult.success()).isTrue();
        assertThat(syncResult.resultSummary()).containsEntry("recordsProcessed", 150);

        JobHandler reportGen = handlerRegistry.getHandler(JobType.REPORT_GENERATION);
        JobExecutionResult reportResult = reportGen.execute(new JobExecutionContext(
                jobId,
                executionId,
                1,
                Map.of("reportType", "Weekly Revenue", "format", "JSON", "sections", 2)
        ));

        assertThat(reportResult.success()).isTrue();
        assertThat(reportResult.resultSummary()).containsEntry("sectionsGenerated", 2);

        List<JobLog> logs = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                executionId, 0L, PageRequest.of(0, 20));
        assertThat(logs).hasSizeGreaterThanOrEqualTo(4);
        assertThat(logs).allSatisfy(entry -> {
            assertThat(entry.getExecutionId()).isEqualTo(executionId);
            assertThat(entry.getLevel()).isEqualTo(LogLevel.INFO);
            assertThat(entry.getLoggedAt()).isNotNull();
        });
    }

    @Test
    void simulatedFailureSecretIsRedactedInPersistedLogsAndOuterRollbackDoesNotRevertLog() throws Exception {
        JobHandler dataSync = handlerRegistry.getHandler(JobType.DATA_SYNC);
        JobExecutionResult result = dataSync.execute(new JobExecutionContext(
                jobId,
                executionId,
                1,
                Map.of(
                        "source", "orders",
                        "destination", "analytics",
                        "simulateFailure", true,
                        "failureReason", "Connection failed with password=topsecret and Authorization: Bearer tok999"
                )
        ));

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).doesNotContain("topsecret").doesNotContain("tok999").contains("[REDACTED]");

        List<JobLog> logs = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                executionId, 0L, PageRequest.of(0, 20));
        assertThat(logs).anySatisfy(entry -> {
            assertThat(entry.getLevel()).isEqualTo(LogLevel.ERROR);
            assertThat(entry.getMessage())
                    .doesNotContain("topsecret")
                    .doesNotContain("tok999")
                    .contains("[REDACTED]");
        });

        // Verify PROPAGATION_REQUIRES_NEW commits log independently of an outer transaction rollback
        TransactionTemplate outerTx = new TransactionTemplate(transactionManager);
        outerTx.executeWithoutResult(status -> {
            jobLogService.info(executionId, "Committed independently despite outer rollback");
            status.setRollbackOnly();
        });

        List<JobLog> afterRollback = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                executionId, 0L, PageRequest.of(0, 30));
        assertThat(afterRollback).anyMatch(entry ->
                "Committed independently despite outer rollback".equals(entry.getMessage()));
    }

    @Test
    void runnerBatchesNormalExecutionLifecycleLogsIntoPostgresAndFlushesErrorsWithRedaction() {
        Worker worker = new Worker();
        worker.setId("worker-batch-log-" + UUID.randomUUID());
        worker.setHostname("localhost");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(4);
        worker.setActiveJobs(0);
        workerRepository.save(worker);

        Job okJob = new Job();
        okJob.setCreatedBy(testUser.getId());
        okJob.setName("batch-log-ok");
        okJob.setJobType(JobType.DATA_SYNC);
        okJob.setPriority(JobPriority.NORMAL);
        okJob.setStatus(JobStatus.QUEUED);
        okJob.setPayload(Map.of("source", "orders", "destination", "warehouse", "recordCount", 100, "batchSize", 50));
        okJob = jobRepository.save(okJob);

        ClaimedJob okClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult okResult = jobExecutionRunner.execute(okClaim);
        assertThat(okResult.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        List<JobLog> okLogs = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                okClaim.executionId(), 0L, PageRequest.of(0, 20));
        assertThat(okLogs).hasSize(4);
        assertThat(okLogs.get(0).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(okLogs.get(0).getMessage()).contains("Starting execution attempt");
        assertThat(okLogs.get(1).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(okLogs.get(1).getMessage()).contains("Starting simulated data sync");
        assertThat(okLogs.get(2).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(okLogs.get(2).getMessage()).contains("Completed simulated data sync");
        assertThat(okLogs.get(3).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(okLogs.get(3).getMessage()).contains("Execution completed");

        Job failJob = new Job();
        failJob.setCreatedBy(testUser.getId());
        failJob.setName("batch-log-fail");
        failJob.setJobType(JobType.DATA_SYNC);
        failJob.setPriority(JobPriority.NORMAL);
        failJob.setStatus(JobStatus.QUEUED);
        failJob.setMaxRetries(0);
        failJob.setPayload(Map.of(
                "source", "orders",
                "destination", "warehouse",
                "simulateFailure", true,
                "failureReason", "Connection failed with password=secret-abc-123 and Authorization: Bearer tok-abc-123"
        ));
        failJob = jobRepository.save(failJob);

        ClaimedJob failClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult failResult = jobExecutionRunner.execute(failClaim);
        assertThat(failResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);

        List<JobLog> failLogs = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                failClaim.executionId(), 0L, PageRequest.of(0, 20));
        assertThat(failLogs).hasSize(4);
        assertThat(failLogs.get(0).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(failLogs.get(1).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(failLogs.get(2).getLevel()).isEqualTo(LogLevel.ERROR);
        assertThat(failLogs.get(2).getMessage())
                .doesNotContain("secret-abc-123")
                .doesNotContain("tok-abc-123")
                .contains("[REDACTED]");
        assertThat(failLogs.get(3).getLevel()).isEqualTo(LogLevel.ERROR);
    }
}

