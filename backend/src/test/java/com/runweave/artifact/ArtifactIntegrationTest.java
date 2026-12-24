package com.runweave.artifact;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ArtifactStatus;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxPublisher;
import com.runweave.worker.ClaimedJob;
import com.runweave.worker.FinalizationOutcome;
import com.runweave.worker.FinalizationResult;
import com.runweave.worker.JobClaimService;
import com.runweave.worker.JobExecutionFinalizer;
import com.runweave.worker.JobExecutionRunner;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRepository;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.ReportGenerationJobHandler;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.scheduler.initial-delay-ms=600000",
        "runweave.worker.heartbeat-initial-delay-ms=600000"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class ArtifactIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @TempDir
    static Path tempArtifactsDir;

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("runweave.artifacts.storage-dir", () -> tempArtifactsDir.toString());
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private ArtifactService artifactService;
    @Autowired private ArtifactRepository artifactRepository;
    @Autowired private ArtifactStorageProperties storageProperties;
    @Autowired private StagedArtifactCleanupScheduler cleanupScheduler;
    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionRunner jobExecutionRunner;
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private ReportGenerationJobHandler reportGenerationJobHandler;
    @Autowired private JobRepository jobRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobExecutionRepository jobExecutionRepository;
    @Autowired private JobLeaseService jobLeaseService;
    @Autowired private OutboxPublisher outboxPublisher;
    @Autowired private DeadLetterJobRepository deadLetterJobRepository;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private UserRepository userRepository;
    @Autowired private JwtService jwtService;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private DataSource dataSource;
    @Autowired private RunWeaveProperties runWeaveProperties;

    private User ownerUser;
    private User otherUser;
    private User adminUser;
    private String ownerAuth;
    private String otherAuth;
    private String adminAuth;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM artifacts");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");

        ownerUser = saveUser("artifact-owner-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        otherUser = saveUser("artifact-other-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminUser = saveUser("artifact-admin-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);

        ownerAuth = "Bearer " + jwtService.generateAccessToken(ownerUser);
        otherAuth = "Bearer " + jwtService.generateAccessToken(otherUser);
        adminAuth = "Bearer " + jwtService.generateAccessToken(adminUser);
    }

    @Test
    void persistsArtifactEnforcesUniqueExecutionAndCompositeJobExecutionForeignKey() {
        Worker worker = createWorker("artifact-worker-uq");
        Job jobA = createQueuedJob(ownerUser.getId(), Map.of("reportType", "daily-reconciliation"));
        ClaimedJob claimA = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        Job jobB = createQueuedJob(ownerUser.getId(), Map.of("reportType", "other-job"));
        ClaimedJob claimB = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        byte[] content = "pdf-bytes".getBytes(StandardCharsets.UTF_8);
        Artifact staged = artifactService.stageArtifact(
                jobA.getId(), claimA.executionId(), "daily.pdf", "application/pdf", "PDF", content);

        assertThat(staged.getId()).isNotNull();
        assertThat(staged.getStatus()).isEqualTo(ArtifactStatus.STAGED);
        assertThat(Files.exists(tempArtifactsDir.resolve(staged.getStorageKey()))).isTrue();

        // Composite FK rejects mismatched (jobA.id, claimB.executionId)
        assertThatThrownBy(() -> artifactService.stageArtifact(
                jobA.getId(), claimB.executionId(), "mismatch.pdf", "application/pdf", "PDF", content))
                .isInstanceOf(DataIntegrityViolationException.class);

        // Unique execution_id rejects duplicate artifact for same execution
        assertThatThrownBy(() -> artifactService.stageArtifact(
                jobA.getId(), claimA.executionId(), "duplicate.pdf", "application/pdf", "PDF", content))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(artifactRepository.findByExecutionId(claimA.executionId())).isPresent();
    }

    @Test
    void concurrentStagingForSameExecutionDoesNotOverwriteOrDeleteWinningFile() throws Exception {
        Worker worker = createWorker("artifact-worker-conc-stage");
        Job job = createQueuedJob(ownerUser.getId(), Map.of("reportType", "concurrent-stage"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        byte[] content1 = "payload-one".getBytes(StandardCharsets.UTF_8);
        byte[] content2 = "payload-two".getBytes(StandardCharsets.UTF_8);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        List<Artifact> successes = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<Object> f1 = pool.submit(() -> {
                ready.countDown();
                start.await();
                return artifactService.stageArtifact(
                        job.getId(), claim.executionId(), "first.pdf", "application/pdf", "PDF", content1);
            });
            Future<Object> f2 = pool.submit(() -> {
                ready.countDown();
                start.await();
                return artifactService.stageArtifact(
                        job.getId(), claim.executionId(), "second.pdf", "application/pdf", "PDF", content2);
            });

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            for (Future<Object> future : List.of(f1, f2)) {
                try {
                    successes.add((Artifact) future.get(10, TimeUnit.SECONDS));
                } catch (Exception ex) {
                    failures.add(ex.getCause());
                }
            }
        }

        assertThat(successes).hasSize(1);
        assertThat(failures).hasSize(1);
        assertThat(failures.getFirst()).isInstanceOf(DataIntegrityViolationException.class);

        Artifact winner = successes.getFirst();
        byte[] expectedBytes = "first.pdf".equals(winner.getFilename()) ? content1 : content2;
        Path winnerPath = tempArtifactsDir.resolve(winner.getStorageKey());
        assertThat(Files.exists(winnerPath)).isTrue();
        assertThat(Files.readAllBytes(winnerPath)).isEqualTo(expectedBytes);
        assertThat(artifactRepository.findByExecutionId(claim.executionId())).get()
                .extracting(Artifact::getStorageKey)
                .isEqualTo(winner.getStorageKey());
    }

    @Test
    void successfulFencedFinalizationPromotesArtifactAndEnforcesDerivedOwnershipOnDownload() throws Exception {
        Worker worker = createWorker("artifact-worker-ok");
        // Attempt to spoof ownership in job payload: must be ignored in favor of job.createdBy
        Job job = createQueuedJob(ownerUser.getId(), Map.of(
                "reportType", "monthly-ledger",
                "ownerId", otherUser.getId().toString(),
                "createdBy", otherUser.getId().toString()
        ));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        byte[] reportBytes = "id,amount\n1,42.50\n".getBytes(StandardCharsets.UTF_8);
        Artifact staged = artifactService.stageArtifact(
                job.getId(), claim.executionId(), "ledger.csv", "text/csv", "CSV", reportBytes);

        // STAGED artifact must not be downloadable before promotion
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", staged.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());

        FinalizationResult result = finalizer.finalizeSuccess(claim, Map.of("artifactId", staged.getId().toString()));
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        Artifact promoted = artifactRepository.findById(staged.getId()).orElseThrow();
        assertThat(promoted.getStatus()).isEqualTo(ArtifactStatus.READY);

        // Unauthenticated -> 401
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", promoted.getId()))
                .andExpect(status().isUnauthorized());

        // Other USER (even though spoofed in payload) -> 403
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", promoted.getId())
                        .header(HttpHeaders.AUTHORIZATION, otherAuth))
                .andExpect(status().isForbidden());

        // Owner USER -> 200
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", promoted.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CONTENT_TYPE, "text/csv"))
                .andExpect(header().string(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"ledger.csv\""))
                .andExpect(header().string("X-Content-Type-Options", "nosniff"))
                .andExpect(header().string("X-Artifact-Sha256", promoted.getSha256Checksum()))
                .andExpect(content().bytes(reportBytes));

        // ADMIN -> 200
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", promoted.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(content().bytes(reportBytes));
    }

    @Test
    void fencedOutFinalizationAndPromotionFailureDoNotCompleteJobOrExposeArtifact() throws Exception {
        Worker worker = createWorker("artifact-worker-fence");
        Job job = createQueuedJob(ownerUser.getId(), Map.of("reportType", "fenced-report"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        Artifact staged = artifactService.stageArtifact(
                job.getId(), claim.executionId(), "fenced.json", "application/json", "JSON",
                "{\"status\":\"draft\"}".getBytes(StandardCharsets.UTF_8));

        ClaimedJob staleEpochClaim = new ClaimedJob(
                claim.jobId(), claim.executionId(), claim.workerId(),
                claim.jobType(), claim.payload(), claim.attemptNumber(),
                claim.leaseEpoch() + 1, claim.leaseToken(), claim.leaseExpiresAt(), claim.timeoutMs());

        assertThat(finalizer.finalizeSuccess(staleEpochClaim, Map.of()).fencedOut()).isTrue();
        assertThat(artifactRepository.findById(staged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.STAGED);

        // Promotion failure rolls back job completion, execution status, and worker capacity
        ArtifactRepository failingArtifactRepo = (ArtifactRepository) Proxy.newProxyInstance(
                ArtifactRepository.class.getClassLoader(),
                new Class<?>[]{ArtifactRepository.class},
                (proxy, method, args) -> {
                    if ("promoteStagedToReady".equals(method.getName())) {
                        throw new DataIntegrityViolationException("Simulated promotion failure");
                    }
                    try {
                        return method.invoke(artifactRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );
        JobExecutionFinalizer failingFinalizer = new JobExecutionFinalizer(
                jobRepository, workerRepository, jobExecutionRepository,
                jobLeaseService, outboxPublisher, deadLetterJobRepository,
                failingArtifactRepo, objectMapper, transactionManager);

        assertThatThrownBy(() -> failingFinalizer.finalizeSuccess(claim, Map.of()))
                .isInstanceOf(DataIntegrityViolationException.class);
        assertThat(jobRepository.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(jobExecutionRepository.findById(claim.executionId()).orElseThrow().getStatus())
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(workerRepository.findById(worker.getId()).orElseThrow().getActiveJobs()).isEqualTo(1);
        assertThat(artifactRepository.findById(staged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.STAGED);

        // Expired lease is fenced out without promoting
        jdbcTemplate.update("UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '10 seconds' WHERE id = ?",
                job.getId());
        assertThat(finalizer.finalizeSuccess(claim, Map.of()).fencedOut()).isTrue();
        assertThat(artifactRepository.findById(staged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.STAGED);

        mockMvc.perform(get("/api/v1/artifacts/{id}/download", staged.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", staged.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isNotFound());
    }

    @Test
    void failedExecutionDoesNotPromoteOrExposeArtifact() throws Exception {
        Worker worker = createWorker("artifact-worker-fail");
        Job job = createQueuedJob(ownerUser.getId(), Map.of("reportType", "failed-report"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        Artifact staged = artifactService.stageArtifact(
                job.getId(), claim.executionId(), "partial.pdf", "application/pdf", "PDF",
                "partial".getBytes(StandardCharsets.UTF_8));

        FinalizationResult result = finalizer.finalizeFailure(claim, "Render failure", false, false);
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);

        Artifact afterFailure = artifactRepository.findById(staged.getId()).orElseThrow();
        assertThat(afterFailure.getStatus()).isEqualTo(ArtifactStatus.STAGED);

        mockMvc.perform(get("/api/v1/artifacts/{id}/download", staged.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", staged.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isNotFound());
    }

    @Test
    void cleansUpOldFailedAndTimedOutStagedArtifactsWhilePreservingRunningSucceededAndConcurrentlyPromoted() {
        assertThat(cleanupScheduler).isNotNull();
        Worker worker = createWorker("artifact-worker-cleanup");

        // 1. Old STAGED artifact on FAILED execution -> cleaned
        Job failedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "fail-old"));
        ClaimedJob failedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact oldFailedStaged = artifactService.stageArtifact(
                failedJob.getId(), failedClaim.executionId(), "failed-old.pdf", "application/pdf", "PDF",
                "fail-old".getBytes(StandardCharsets.UTF_8));
        finalizer.finalizeFailure(failedClaim, "crash", false, false);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '3 hours' WHERE id = ?",
                oldFailedStaged.getId());

        // 2. Old STAGED artifact on TIMED_OUT execution -> cleaned
        Job timedOutJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "timeout-old"));
        ClaimedJob timedOutClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact oldTimedOutStaged = artifactService.stageArtifact(
                timedOutJob.getId(), timedOutClaim.executionId(), "timeout-old.pdf", "application/pdf", "PDF",
                "timeout-old".getBytes(StandardCharsets.UTF_8));
        finalizer.finalizeFailure(timedOutClaim, "timed out", false, true);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '3 hours' WHERE id = ?",
                oldTimedOutStaged.getId());

        // 3. Fresh STAGED artifact on FAILED execution (created_at >= cutoff) -> NOT cleaned yet
        Job freshFailedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "fail-fresh"));
        ClaimedJob freshFailedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact freshFailedStaged = artifactService.stageArtifact(
                freshFailedJob.getId(), freshFailedClaim.executionId(), "failed-fresh.pdf", "application/pdf", "PDF",
                "fail-fresh".getBytes(StandardCharsets.UTF_8));
        finalizer.finalizeFailure(freshFailedClaim, "recent crash", false, false);

        // 4. Old STAGED artifact attached to RUNNING execution -> NEVER cleaned
        Job runningJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "running-old"));
        ClaimedJob runningClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact oldRunningStaged = artifactService.stageArtifact(
                runningJob.getId(), runningClaim.executionId(), "running-old.pdf", "application/pdf", "PDF",
                "running-old".getBytes(StandardCharsets.UTF_8));
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '5 hours' WHERE id = ?",
                oldRunningStaged.getId());

        // 5. Old STAGED artifact on SUCCEEDED execution (DATA_SYNC, if an unpromoted row exists) -> NEVER cleaned
        Job succeededJob = createQueuedJob(ownerUser.getId(), JobType.DATA_SYNC, Map.of("source", "crm", "destination", "dw"));
        ClaimedJob succeededClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        assertThat(finalizer.finalizeSuccess(succeededClaim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        Artifact oldSucceededStaged = artifactService.stageArtifact(
                succeededJob.getId(), succeededClaim.executionId(), "succeeded-staged.pdf", "application/pdf", "PDF",
                "succeeded-staged".getBytes(StandardCharsets.UTF_8));
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '5 hours' WHERE id = ?",
                oldSucceededStaged.getId());

        // 6. Old READY artifact -> NEVER cleaned
        Job readyJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "ready-keep"));
        ClaimedJob readyClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact readyArtifact = artifactService.stageArtifact(
                readyJob.getId(), readyClaim.executionId(), "ready.pdf", "application/pdf", "PDF",
                "ready".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(readyClaim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '7 days' WHERE id = ?",
                readyArtifact.getId());

        int cleaned = artifactService.cleanupAbandonedStagedArtifacts();
        assertThat(cleaned).isEqualTo(2);

        assertThat(artifactRepository.findById(oldFailedStaged.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(oldFailedStaged.getStorageKey()))).isFalse();

        assertThat(artifactRepository.findById(oldTimedOutStaged.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(oldTimedOutStaged.getStorageKey()))).isFalse();

        assertThat(artifactRepository.findById(freshFailedStaged.getId())).isPresent();
        assertThat(Files.exists(tempArtifactsDir.resolve(freshFailedStaged.getStorageKey()))).isTrue();

        assertThat(artifactRepository.findById(oldRunningStaged.getId()))
                .get().extracting(Artifact::getStatus).isEqualTo(ArtifactStatus.STAGED);
        assertThat(Files.exists(tempArtifactsDir.resolve(oldRunningStaged.getStorageKey()))).isTrue();

        assertThat(artifactRepository.findById(oldSucceededStaged.getId()))
                .get().extracting(Artifact::getStatus).isEqualTo(ArtifactStatus.STAGED);
        assertThat(Files.exists(tempArtifactsDir.resolve(oldSucceededStaged.getStorageKey()))).isTrue();

        assertThat(artifactRepository.findById(readyArtifact.getId()))
                .get().extracting(Artifact::getStatus).isEqualTo(ArtifactStatus.READY);
        assertThat(Files.exists(tempArtifactsDir.resolve(readyArtifact.getStorageKey()))).isTrue();

        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM job_executions WHERE id = ?",
                String.class,
                runningClaim.executionId())).isEqualTo(ExecutionStatus.RUNNING.name());
    }

    @Test
    void cleanupDoesNotDeleteConcurrentlyPromotedReadyArtifactInPostgres() {
        Worker worker = createWorker("artifact-worker-race-clean");
        Job job = createQueuedJob(ownerUser.getId(), Map.of("reportType", "race-clean"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        Artifact staged = artifactService.stageArtifact(
                job.getId(), claim.executionId(), "race.pdf", "application/pdf", "PDF",
                "race-bytes".getBytes(StandardCharsets.UTF_8));
        // Create an abandoned candidate match first, then simulate concurrent promotion before lockStagedById
        jdbcTemplate.update("UPDATE job_executions SET status = 'FAILED' WHERE id = ?", claim.executionId());
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '3 hours' WHERE id = ?",
                staged.getId());

        ArtifactRepository racingRepo = (ArtifactRepository) Proxy.newProxyInstance(
                ArtifactRepository.class.getClassLoader(),
                new Class<?>[]{ArtifactRepository.class},
                (proxy, method, args) -> {
                    Object res = method.invoke(artifactRepository, args);
                    if ("findAbandonedStagedArtifacts".equals(method.getName())) {
                        // Simulate another transaction promoting the artifact to READY before cleanup locks it
                        new TransactionTemplate(transactionManager).executeWithoutResult(
                                s -> artifactRepository.promoteStagedToReady(claim.executionId(), job.getId()));
                    }
                    return res;
                }
        );
        ArtifactService racingCleanupService = new ArtifactService(
                racingRepo, jobRepository, storageProperties, transactionManager);

        int cleaned = racingCleanupService.cleanupAbandonedStagedArtifacts();
        assertThat(cleaned).isZero();
        assertThat(artifactRepository.findById(staged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.READY);
        assertThat(Files.exists(tempArtifactsDir.resolve(staged.getStorageKey()))).isTrue();
    }

    @Test
    void orphanCleanupDeletesOldUnreferencedFilesWhilePreservingReferencedAndRecentFiles() throws Exception {
        Worker worker = createWorker("artifact-worker-orphan");
        Job stagedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "staged-ref"));
        ClaimedJob stagedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact referencedStaged = artifactService.stageArtifact(
                stagedJob.getId(), stagedClaim.executionId(), "staged.pdf", "application/pdf", "PDF",
                "staged-ref".getBytes(StandardCharsets.UTF_8));

        Job readyJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "ready-ref"));
        ClaimedJob readyClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact referencedReady = artifactService.stageArtifact(
                readyJob.getId(), readyClaim.executionId(), "ready.pdf", "application/pdf", "PDF",
                "ready-ref".getBytes(StandardCharsets.UTF_8));
        finalizer.finalizeSuccess(readyClaim, Map.of());

        // Even if referenced files have old mtimes, orphan cleanup must preserve them
        FileTime oldTime = FileTime.from(Instant.now().minus(48, ChronoUnit.HOURS));
        Path stagedPath = tempArtifactsDir.resolve(referencedStaged.getStorageKey());
        Path readyPath = tempArtifactsDir.resolve(referencedReady.getStorageKey());
        Files.setLastModifiedTime(stagedPath, oldTime);
        Files.setLastModifiedTime(readyPath, oldTime);

        // Recent unreferenced file and recent .staging-*.tmp -> must be preserved
        Path recentOrphan = tempArtifactsDir.resolve("recent-job/exec/stage/new-orphan.pdf");
        Path recentTemp = tempArtifactsDir.resolve("recent-job/exec/stage/.staging-1234.tmp");
        Files.createDirectories(recentOrphan.getParent());
        Files.writeString(recentOrphan, "recent");
        Files.writeString(recentTemp, "tmp");

        // Old unreferenced file and old .staging-*.tmp -> must be cleaned up
        Path oldOrphan = tempArtifactsDir.resolve("old-job/exec/stage/old-orphan.pdf");
        Path oldTemp = tempArtifactsDir.resolve("old-job/exec/stage/.staging-crashed.tmp");
        Files.createDirectories(oldOrphan.getParent());
        Files.writeString(oldOrphan, "old-orphan");
        Files.writeString(oldTemp, "old-tmp");
        Files.setLastModifiedTime(oldOrphan, oldTime);
        Files.setLastModifiedTime(oldTemp, oldTime);

        int removed = artifactService.cleanupOrphanFiles();
        assertThat(removed).isEqualTo(2);

        assertThat(Files.exists(stagedPath)).isTrue();
        assertThat(Files.exists(readyPath)).isTrue();
        assertThat(Files.exists(recentOrphan)).isTrue();
        assertThat(Files.exists(recentTemp)).isTrue();
        assertThat(Files.exists(oldOrphan)).isFalse();
        assertThat(Files.exists(oldTemp)).isFalse();
    }

    @Test
    void concurrentOrphanScanAndStagingPreservesInProgressFileWithoutBlockingUnrelatedStaging(
            @TempDir Path isolatedRoot) throws Exception {
        Worker worker = createWorker("artifact-worker-conc-orphan");
        Job inFlightJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "in-flight"));
        ClaimedJob inFlightClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        Job unrelatedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "unrelated"));
        ClaimedJob unrelatedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        ArtifactStorageProperties isolatedProps = new ArtifactStorageProperties(
                isolatedRoot.toString(), Duration.ofHours(1), Duration.ofHours(24), 300_000L);

        CountDownLatch fileWrittenLatch = new CountDownLatch(1);
        CountDownLatch allowDbCommitLatch = new CountDownLatch(1);

        ArtifactRepository pausedRepo = (ArtifactRepository) Proxy.newProxyInstance(
                ArtifactRepository.class.getClassLoader(),
                new Class<?>[]{ArtifactRepository.class},
                (proxy, method, args) -> {
                    if ("saveAndFlush".equals(method.getName())) {
                        fileWrittenLatch.countDown();
                        if (!allowDbCommitLatch.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting for concurrent orphan scan check");
                        }
                    }
                    try {
                        return method.invoke(artifactRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );

        ArtifactService pausedStagingService = new ArtifactService(
                pausedRepo, jobRepository, isolatedProps, transactionManager);
        ArtifactService concurrentService = new ArtifactService(
                artifactRepository, jobRepository, isolatedProps, transactionManager);

        byte[] inFlightBytes = "in-flight-report".getBytes(StandardCharsets.UTF_8);
        byte[] unrelatedBytes = "unrelated-report".getBytes(StandardCharsets.UTF_8);

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<Artifact> stagedFuture = pool.submit(() -> pausedStagingService.stageArtifact(
                    inFlightJob.getId(), inFlightClaim.executionId(),
                    "in-flight.pdf", "application/pdf", "PDF", inFlightBytes));

            try {
                assertThat(fileWrittenLatch.await(10, TimeUnit.SECONDS)).isTrue();

                // Verify the file exists on disk while DB metadata has not yet been committed
                List<Path> stagedFiles;
                try (var walk = Files.walk(isolatedRoot)) {
                    stagedFiles = walk.filter(Files::isRegularFile).toList();
                }
                assertThat(stagedFiles).hasSize(1);
                Path inFlightFile = stagedFiles.getFirst();
                assertThat(Files.readAllBytes(inFlightFile)).isEqualTo(inFlightBytes);
                assertThat(artifactRepository.findByExecutionId(inFlightClaim.executionId())).isEmpty();

                // Even with an aggressive future cutoff, orphan cleanup must skip the in-progress file
                int deleted = concurrentService.cleanupOrphanFiles(Instant.now().plus(1, ChronoUnit.HOURS));
                assertThat(deleted).isZero();
                assertThat(Files.exists(inFlightFile)).isTrue();

                // Unrelated staging must proceed concurrently without being blocked by a global lock
                Artifact unrelatedStaged = concurrentService.stageArtifact(
                        unrelatedJob.getId(), unrelatedClaim.executionId(),
                        "unrelated.csv", "text/csv", "CSV", unrelatedBytes);
                assertThat(Files.readAllBytes(isolatedRoot.resolve(unrelatedStaged.getStorageKey())))
                        .isEqualTo(unrelatedBytes);
            } finally {
                allowDbCommitLatch.countDown();
            }

            Artifact completedInFlight = stagedFuture.get(10, TimeUnit.SECONDS);
            assertThat(completedInFlight.getStatus()).isEqualTo(ArtifactStatus.STAGED);
            assertThat(Files.readAllBytes(isolatedRoot.resolve(completedInFlight.getStorageKey())))
                    .isEqualTo(inFlightBytes);
        }
    }

    @Test
    void reportGenerationRunnerProducesDownloadableCsvAndJsonArtifactsOnlyAfterSuccess() throws Exception {
        Worker worker = createWorker("artifact-worker-e2e-report");

        // 1. Real CSV generation with commas, quotes, line breaks, and Unicode
        Job csvJob = createQueuedJob(ownerUser.getId(), Map.of(
                "reportType", "Q4 \"Summary\", Report\nCafé",
                "format", "CSV",
                "sections", List.of("Revenue, Net", "Multi\nLine", "Unicode 日本語")
        ));
        ClaimedJob csvClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult csvFinalized = jobExecutionRunner.execute(csvClaim);
        assertThat(csvFinalized.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        JobExecution csvExecution = jobExecutionRepository.findById(csvClaim.executionId()).orElseThrow();
        Map<String, Object> csvSummary = csvExecution.getResultSummary();
        assertThat(csvSummary)
                .containsEntry("format", "CSV")
                .containsEntry("contentType", "text/csv")
                .containsEntry("sectionsGenerated", 3)
                .containsKeys("artifactId", "artifactName", "fileSize", "sha256Checksum")
                .doesNotContainKey("downloadUrl");

        UUID csvArtifactId = UUID.fromString(csvSummary.get("artifactId").toString());
        Artifact csvArtifact = artifactRepository.findById(csvArtifactId).orElseThrow();
        assertThat(csvArtifact.getStatus()).isEqualTo(ArtifactStatus.READY);

        byte[] downloadedCsv = mockMvc.perform(get("/api/v1/artifacts/{id}/download", csvArtifactId)
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CONTENT_TYPE, "text/csv"))
                .andReturn()
                .getResponse()
                .getContentAsByteArray();

        String csvText = new String(downloadedCsv, StandardCharsets.UTF_8);
        assertThat(csvText).startsWith("job_id,execution_id,attempt_number,report_type,format,section_index,section_name,status\n");
        assertThat(csvText).contains("\"Q4 \"\"Summary\"\", Report\nCafé\"");
        assertThat(csvText).contains("\"Revenue, Net\"");
        assertThat(csvText).contains("\"Multi\nLine\"");
        assertThat(csvText).contains("Unicode 日本語");

        // Another user still gets 403
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", csvArtifactId)
                        .header(HttpHeaders.AUTHORIZATION, otherAuth))
                .andExpect(status().isForbidden());

        // 2. Real JSON generation
        Job jsonJob = createQueuedJob(ownerUser.getId(), Map.of(
                "reportType", "Daily Audit",
                "format", "JSON",
                "sections", List.of("Summary", "Exceptions")
        ));
        ClaimedJob jsonClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult jsonFinalized = jobExecutionRunner.execute(jsonClaim);
        assertThat(jsonFinalized.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        JobExecution jsonExecution = jobExecutionRepository.findById(jsonClaim.executionId()).orElseThrow();
        UUID jsonArtifactId = UUID.fromString(jsonExecution.getResultSummary().get("artifactId").toString());

        byte[] downloadedJson = mockMvc.perform(get("/api/v1/artifacts/{id}/download", jsonArtifactId)
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CONTENT_TYPE, "application/json"))
                .andReturn()
                .getResponse()
                .getContentAsByteArray();

        Map<String, Object> parsedJson = objectMapper.readValue(downloadedJson, new TypeReference<>() {});
        assertThat(parsedJson).containsKeys("metadata", "sections");
        @SuppressWarnings("unchecked")
        Map<String, Object> metadata = (Map<String, Object>) parsedJson.get("metadata");
        assertThat(metadata)
                .containsEntry("jobId", jsonJob.getId().toString())
                .containsEntry("executionId", jsonClaim.executionId().toString())
                .containsEntry("reportType", "Daily Audit")
                .containsEntry("format", "JSON")
                .containsEntry("sectionCount", 2);
    }

    @Test
    void reportGenerationUnsupportedFormatCancellationFencingAndRetryNeverExposeUnpromotedArtifacts() throws Exception {
        Worker worker = createWorker("artifact-worker-e2e-safety");

        // 1. Unsupported format fails non-retryably -> FAILED_DEAD_LETTERED, zero artifacts created
        Job unsupportedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "Board Deck", "format", "XLSX"));
        ClaimedJob unsupportedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult unsupportedResult = jobExecutionRunner.execute(unsupportedClaim);
        assertThat(unsupportedResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);
        assertThat(artifactRepository.findByExecutionId(unsupportedClaim.executionId())).isEmpty();

        // 2. Cancelled ExecutionControl -> zero artifacts created
        Job cancelledJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "Cancelled", "format", "CSV"));
        ClaimedJob cancelledClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        ExecutionControl cancelledControl = ExecutionControl.unbounded();
        cancelledControl.cancel();
        FinalizationResult cancelledResult = jobExecutionRunner.execute(cancelledClaim, cancelledControl);
        assertThat(cancelledResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
        assertThat(artifactRepository.findByExecutionId(cancelledClaim.executionId())).isEmpty();

        // 3a. Stale epoch is fenced out at finalization and never promotes or exposes any READY artifact
        Job preStaleJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "PreStale", "format", "CSV"));
        ClaimedJob preStaleClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        ClaimedJob staleClaim = new ClaimedJob(
                preStaleClaim.jobId(), preStaleClaim.executionId(), preStaleClaim.workerId(),
                preStaleClaim.jobType(), preStaleClaim.payload(), preStaleClaim.attemptNumber(),
                preStaleClaim.leaseEpoch() + 1, preStaleClaim.leaseToken(),
                preStaleClaim.leaseExpiresAt(), preStaleClaim.timeoutMs());
        FinalizationResult preStaleResult = jobExecutionRunner.execute(staleClaim);
        assertThat(preStaleResult.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);
        assertThat(jobRepository.findById(preStaleClaim.jobId()).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);
        var preStaleArtifact = artifactRepository.findByExecutionId(preStaleClaim.executionId());
        if (preStaleArtifact.isPresent()) {
            assertThat(preStaleArtifact.get().getStatus()).isEqualTo(ArtifactStatus.STAGED);
            mockMvc.perform(get("/api/v1/artifacts/{id}/download", preStaleArtifact.get().getId())
                            .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                    .andExpect(status().isNotFound());
        }
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", preStaleJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));
        jdbcTemplate.update("UPDATE workers SET active_jobs = 0 WHERE id = ?", worker.getId());

        // 3b. Fenced-out after handler stages artifact: artifact remains STAGED (404), retry uses new executionId
        Job fencedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "Fenced", "format", "CSV"));
        ClaimedJob fencedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        JobExecutionResult stagedExecutionResult = reportGenerationJobHandler.execute(new JobExecutionContext(
                fencedClaim.jobId(), fencedClaim.executionId(), fencedClaim.attemptNumber(), fencedClaim.payload()));
        assertThat(stagedExecutionResult.success()).isTrue();
        jdbcTemplate.update("UPDATE jobs SET lease_epoch = lease_epoch + 1 WHERE id = ?", fencedJob.getId());
        FinalizationResult fencedResult = finalizer.finalizeSuccess(fencedClaim, stagedExecutionResult.resultSummary());
        assertThat(fencedResult.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);
        Artifact fencedStaged = artifactRepository.findByExecutionId(fencedClaim.executionId()).orElseThrow();
        assertThat(fencedStaged.getStatus()).isEqualTo(ArtifactStatus.STAGED);
        Path attempt1File = tempArtifactsDir.resolve(fencedStaged.getStorageKey());
        byte[] attempt1Bytes = Files.readAllBytes(attempt1File);
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", fencedStaged.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());

        // Requeue the fenced job for attempt 2: retry uses a new executionId and does not overwrite attempt 1's file
        jdbcTemplate.update("UPDATE job_executions SET status = 'TIMED_OUT' WHERE id = ?", fencedClaim.executionId());
        jdbcTemplate.update(
                "UPDATE jobs SET status = 'QUEUED', active_execution_id = NULL, lease_owner = NULL, " +
                        "lease_token = NULL, lease_expires_at = NULL, retry_count = 1 WHERE id = ?",
                fencedJob.getId());
        jdbcTemplate.update("UPDATE workers SET active_jobs = 0 WHERE id = ?", worker.getId());

        ClaimedJob fencedRetryClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        assertThat(fencedRetryClaim.jobId()).isEqualTo(fencedJob.getId());
        assertThat(fencedRetryClaim.attemptNumber()).isEqualTo(2);
        assertThat(fencedRetryClaim.executionId()).isNotEqualTo(fencedClaim.executionId());
        FinalizationResult fencedRetryResult = jobExecutionRunner.execute(fencedRetryClaim);
        assertThat(fencedRetryResult.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        Artifact fencedRetryArtifact = artifactRepository.findByExecutionId(fencedRetryClaim.executionId()).orElseThrow();
        assertThat(fencedRetryArtifact.getStatus()).isEqualTo(ArtifactStatus.READY);
        assertThat(fencedRetryArtifact.getStorageKey()).isNotEqualTo(fencedStaged.getStorageKey());
        assertThat(Files.readAllBytes(attempt1File)).isEqualTo(attempt1Bytes);
        assertThat(artifactRepository.findById(fencedStaged.getId()).orElseThrow().getStatus())
                .isEqualTo(ArtifactStatus.STAGED);

        // 4. Failed attempt stages no artifact; retry uses new executionId and succeeds cleanly
        Job retryJob = createQueuedJob(ownerUser.getId(), Map.of(
                "reportType", "Retry Report",
                "format", "JSON",
                "simulateFailure", true,
                "retryable", true
        ));
        ClaimedJob attempt1 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult attempt1Result = jobExecutionRunner.execute(attempt1);
        assertThat(attempt1Result.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
        assertThat(artifactRepository.findByExecutionId(attempt1.executionId())).isEmpty();

        // Simulate retry promotion & clear simulateFailure on attempt 2 payload
        jdbcTemplate.update(
                "UPDATE jobs SET status = 'QUEUED', next_run_at = NULL, payload = CAST(? AS jsonb) WHERE id = ?",
                "{\"reportType\":\"Retry Report\",\"format\":\"JSON\",\"simulateFailure\":false}",
                retryJob.getId());
        ClaimedJob attempt2 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        assertThat(attempt2.attemptNumber()).isEqualTo(2);
        assertThat(attempt2.executionId()).isNotEqualTo(attempt1.executionId());

        FinalizationResult attempt2Result = jobExecutionRunner.execute(attempt2);
        assertThat(attempt2Result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);
        Artifact retryArtifact = artifactRepository.findByExecutionId(attempt2.executionId()).orElseThrow();
        assertThat(retryArtifact.getStatus()).isEqualTo(ArtifactStatus.READY);
        assertThat(retryArtifact.getFilename()).contains(attempt2.executionId().toString());
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", retryArtifact.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CONTENT_TYPE, "application/json"));
    }

    @Test
    void listsOnlyReadyArtifactsForJobAndEnforcesAuthorizationWithoutExposingStorageKeys() throws Exception {
        Worker worker = createWorker("artifact-worker-list-auth");
        Job job = createQueuedJob(ownerUser.getId(), Map.of("reportType", "Daily Recon", "format", "CSV"));
        ClaimedJob claim1 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();

        // Unauthenticated -> 401
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", job.getId()))
                .andExpect(status().isUnauthorized());

        // Missing job -> 404
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", UUID.randomUUID())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());

        // Stage artifact on attempt 1 (STAGED only) -> owner sees empty list, other USER gets 403
        Artifact staged1 = artifactService.stageArtifact(
                job.getId(), claim1.executionId(), "attempt1.csv", "text/csv", "CSV",
                "a,b\n1,2\n".getBytes(StandardCharsets.UTF_8));
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));

        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, otherAuth))
                .andExpect(status().isForbidden());

        // Attempt 1 fails (remains STAGED), attempt 2 completes and promotes READY artifact
        finalizer.finalizeFailure(claim1, "Transient failure", true, false);
        jdbcTemplate.update("UPDATE jobs SET status = 'QUEUED', next_run_at = NULL WHERE id = ?", job.getId());
        ClaimedJob claim2 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact staged2 = artifactService.stageArtifact(
                job.getId(), claim2.executionId(), "attempt2.csv", "text/csv", "CSV",
                "a,b\n3,4\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(claim2, Map.of("artifactId", staged2.getId().toString())).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);

        // Other USER still forbidden -> 403
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, otherAuth))
                .andExpect(status().isForbidden());

        // Owner USER gets ONLY READY artifact metadata without storageKey or local path
        String ownerJson = mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].id").value(staged2.getId().toString()))
                .andExpect(jsonPath("$[0].filename").value("attempt2.csv"))
                .andExpect(jsonPath("$[0].contentType").value("text/csv"))
                .andExpect(jsonPath("$[0].format").value("CSV"))
                .andExpect(jsonPath("$[0].fileSize").value(8))
                .andExpect(jsonPath("$[0].sha256Checksum").value(staged2.getSha256Checksum()))
                .andExpect(jsonPath("$[0].status").value("READY"))
                .andExpect(jsonPath("$[0].createdAt").isNotEmpty())
                .andExpect(jsonPath("$[0].storageKey").doesNotExist())
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(ownerJson).doesNotContain(staged2.getStorageKey());
        assertThat(ownerJson).doesNotContain(staged1.getId().toString());
        assertThat(ownerJson).doesNotContain(tempArtifactsDir.toString());

        // ADMIN can also list the job's READY artifacts
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].id").value(staged2.getId().toString()));
    }

    @Test
    void reportGenerationRunnerProducesDownloadableCorporatePdfArtifactWithChecksumAndOwnership() throws Exception {
        Worker worker = createWorker("artifact-worker-pdf-e2e");
        Map<String, Object> payload = Map.of(
                "reportType", "daily-reconciliation",
                "format", "PDF",
                "title", "Daily Treasury Reconciliation — EMEA (€)",
                "companyName", "RunWeave",
                "confidentiality", "CONFIDENTIAL",
                "executiveSummary", "All regional clearing batches reconciled within SLA tolerance.",
                "sections", List.of(
                        Map.of(
                                "name", "Key Metrics",
                                "type", "METRICS",
                                "metrics", List.of(
                                        Map.of("label", "Batches", "value", "18", "detail", "Settled")
                                )
                        ),
                        Map.of(
                                "name", "Reconciliation Details",
                                "type", "TABLE",
                                "columns", List.of("Category", "Status", "Description"),
                                "rows", List.of(
                                        List.of("Summary", "Generated", "Primary ledger verification"),
                                        List.of("Settlement", "Generated", "Cross-border clearing — Zürich €")
                                )
                        ),
                        Map.of(
                                "name", "Observations",
                                "type", "TEXT",
                                "content", "No unresolved ledger breaks reported for the period."
                        )
                )
        );

        Job pdfJob = createQueuedJob(ownerUser.getId(), payload);
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult result = jobExecutionRunner.execute(claim);
        assertThat(result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        Artifact readyArtifact = artifactRepository.findByExecutionId(claim.executionId()).orElseThrow();
        assertThat(readyArtifact.getStatus()).isEqualTo(ArtifactStatus.READY);
        assertThat(readyArtifact.getContentType()).isEqualTo("application/pdf");
        assertThat(readyArtifact.getFormat()).isEqualTo("PDF");
        assertThat(readyArtifact.getFilename()).endsWith(".pdf");
        assertThat(readyArtifact.getFileSize()).isGreaterThan(0);

        byte[] diskBytes = Files.readAllBytes(tempArtifactsDir.resolve(readyArtifact.getStorageKey()));
        String expectedSha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(diskBytes));
        assertThat(readyArtifact.getFileSize()).isEqualTo(diskBytes.length);
        assertThat(readyArtifact.getSha256Checksum()).isEqualTo(expectedSha);

        // Ready PDF appears in listing without storage key
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", pdfJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].id").value(readyArtifact.getId().toString()))
                .andExpect(jsonPath("$[0].format").value("PDF"))
                .andExpect(jsonPath("$[0].contentType").value("application/pdf"))
                .andExpect(jsonPath("$[0].status").value("READY"))
                .andExpect(jsonPath("$[0].storageKey").doesNotExist());

        // Download access control: 401 anonymous, 403 non-owner, 200 owner and admin
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", readyArtifact.getId()))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", readyArtifact.getId())
                        .header(HttpHeaders.AUTHORIZATION, otherAuth))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", readyArtifact.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CONTENT_TYPE, "application/pdf"));

        byte[] downloadedBytes = mockMvc.perform(get("/api/v1/artifacts/{id}/download", readyArtifact.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CONTENT_TYPE, "application/pdf"))
                .andExpect(header().string(HttpHeaders.CONTENT_DISPOSITION,
                        org.hamcrest.Matchers.containsString(".pdf\"")))
                .andReturn()
                .getResponse()
                .getContentAsByteArray();

        assertThat(downloadedBytes).isEqualTo(diskBytes);
        assertThat(new String(downloadedBytes, 0, 5, StandardCharsets.US_ASCII)).isEqualTo("%PDF-");

        try (PDDocument pdf = Loader.loadPDF(downloadedBytes)) {
            String text = new PDFTextStripper().getText(pdf).replaceAll("\\s+", " ");
            assertThat(text).contains("RUNWEAVE");
            assertThat(text).contains("Daily Treasury Reconciliation — EMEA (€)");
            assertThat(text).contains("Executive Summary");
            assertThat(text).contains("All regional clearing batches reconciled within SLA tolerance.");
            assertThat(text).contains("Reconciliation Details");
            assertThat(text).contains("Cross-border clearing — Zürich €");
            assertThat(text).contains("Page 1 of " + pdf.getNumberOfPages());
        }
    }

    @Test
    void expiredReadyArtifactsCleanupRespectsRetentionActiveJobsFailedDeletesAndBounds() throws Exception {
        Worker worker = createWorker("artifact-worker-ready-retention");

        // 1. Two expired READY artifacts (> 30 days old)
        Job expiredJob1 = createQueuedJob(ownerUser.getId(), Map.of("reportType", "ready-expired-1", "format", "CSV"));
        ClaimedJob expiredClaim1 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact expired1 = artifactService.stageArtifact(
                expiredJob1.getId(), expiredClaim1.executionId(), "expired1.csv", "text/csv", "CSV",
                "a,b\n1,2\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(expiredClaim1, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '35 days' WHERE id = ?",
                expired1.getId());

        Job expiredJob2 = createQueuedJob(ownerUser.getId(), Map.of("reportType", "ready-expired-2", "format", "CSV"));
        ClaimedJob expiredClaim2 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact expired2 = artifactService.stageArtifact(
                expiredJob2.getId(), expiredClaim2.executionId(), "expired2.csv", "text/csv", "CSV",
                "a,b\n3,4\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(expiredClaim2, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '31 days' WHERE id = ?",
                expired2.getId());

        // 2. Unexpired READY artifact (10 days old) -> preserved & downloadable
        Job recentReadyJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "ready-recent", "format", "JSON"));
        ClaimedJob recentClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact recentReady = artifactService.stageArtifact(
                recentReadyJob.getId(), recentClaim.executionId(), "recent.json", "application/json", "JSON",
                "{\"ok\":true}".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(recentClaim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '10 days' WHERE id = ?",
                recentReady.getId());

        // 3. Old READY artifact whose parent job/execution is marked RUNNING -> NEVER deleted
        Job runningProtectedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "ready-running", "format", "CSV"));
        ClaimedJob runningProtectedClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact runningProtected = artifactService.stageArtifact(
                runningProtectedJob.getId(), runningProtectedClaim.executionId(), "running.csv", "text/csv", "CSV",
                "a,b\n5,6\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(runningProtectedClaim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '45 days' WHERE id = ?",
                runningProtected.getId());
        jdbcTemplate.update("UPDATE jobs SET status = 'RUNNING', active_execution_id = ? WHERE id = ?",
                runningProtectedClaim.executionId(), runningProtectedJob.getId());
        jdbcTemplate.update("UPDATE job_executions SET status = 'RUNNING' WHERE id = ?",
                runningProtectedClaim.executionId());

        // Bounded batch = 1 cleans oldest expired artifact (expired1) and leaves expired2 for next run
        Instant cutoff = Instant.now().minus(storageProperties.effectiveReadyRetention());
        assertThat(artifactService.cleanupExpiredReadyArtifacts(cutoff, 1)).isEqualTo(1);
        assertThat(artifactRepository.findById(expired1.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(expired1.getStorageKey()))).isFalse();
        assertThat(Files.exists(tempArtifactsDir.resolve(expiredJob1.getId().toString()))).isFalse();
        assertThat(artifactRepository.findById(expired2.getId())).isPresent();

        // Simulate filesystem deletion failure on expired2 -> DB row moves to DELETING (not exposed) and file is preserved for retry
        ArtifactService failingFsCleanup = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource) {
            @Override
            protected void deleteFileForCleanup(Path targetPath) throws IOException {
                throw new IOException("Simulated disk error during READY cleanup");
            }
        };
        assertThat(failingFsCleanup.cleanupExpiredReadyArtifacts(cutoff, 10)).isZero();
        Artifact retainedDeleting = artifactRepository.findById(expired2.getId()).orElseThrow();
        assertThat(retainedDeleting.getStatus()).isEqualTo(ArtifactStatus.DELETING);
        assertThat(retainedDeleting.getDeletingStartedAt()).isNull();
        assertThat(Files.exists(tempArtifactsDir.resolve(expired2.getStorageKey()))).isTrue();
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", expired2.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", expiredJob2.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));

        // Normal scheduler cleanup recovers the DELETING record, removes expired2, preserves recent + running, and is idempotent
        cleanupScheduler.cleanupAbandonedStagedArtifacts();
        assertThat(cleanupScheduler).isNotNull();
        assertThat(artifactService.cleanupExpiredReadyArtifacts()).isZero();
        assertThat(artifactService.recoverDeletingArtifacts()).isZero();

        assertThat(artifactRepository.findById(expired2.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(expired2.getStorageKey()))).isFalse();
        assertThat(Files.exists(tempArtifactsDir.resolve(expiredJob2.getId().toString()))).isFalse();

        // Historical job/execution audit records remain intact even after READY artifact expiry
        assertThat(jobRepository.findById(expiredJob1.getId())).isPresent();
        assertThat(jobExecutionRepository.findById(expiredClaim1.executionId())).isPresent();

        // Expired artifact download returns 404 and job listing returns empty
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", expired1.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", expiredJob1.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));

        // Unexpired and running-protected READY artifacts remain preserved and downloadable
        assertThat(artifactRepository.findById(recentReady.getId())).isPresent();
        assertThat(Files.exists(tempArtifactsDir.resolve(recentReady.getStorageKey()))).isTrue();
        mockMvc.perform(get("/api/v1/artifacts/{id}/download", recentReady.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk());

        assertThat(artifactRepository.findById(runningProtected.getId())).isPresent();
        assertThat(Files.exists(tempArtifactsDir.resolve(runningProtected.getStorageKey()))).isTrue();

        // Reset synthetic RUNNING state so @BeforeEach FK cleanup remains clean
        jdbcTemplate.update("UPDATE jobs SET status = 'COMPLETED', active_execution_id = NULL WHERE id = ?",
                runningProtectedJob.getId());
        jdbcTemplate.update("UPDATE job_executions SET status = 'SUCCEEDED' WHERE id = ?",
                runningProtectedClaim.executionId());
    }

    @Test
    void multipleWorkersConcurrentlyCleanStagedReadyOrphansAndProtectCrossWorkerInFlightStaging(
            @TempDir Path sharedVolume) throws Exception {
        Worker worker1 = createWorker("artifact-multi-worker-1");
        Worker worker2 = createWorker("artifact-multi-worker-2");
        ArtifactStorageProperties sharedProps = new ArtifactStorageProperties(
                sharedVolume.toString(), Duration.ofHours(1), Duration.ofHours(24),
                Duration.ofDays(30), 300_000L, 100);

        ArtifactService worker1Service = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, sharedProps, transactionManager, dataSource);
        ArtifactService worker2Service = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, sharedProps, transactionManager, dataSource);

        // Seed 6 abandoned STAGED artifacts and 6 expired READY artifacts on sharedVolume
        List<UUID> deletedJobIds = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            Job failedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "multi-staged-" + i));
            ClaimedJob claim = jobClaimService.tryClaimNext((i % 2 == 0 ? worker1 : worker2).getId()).orElseThrow();
            Artifact staged = worker1Service.stageArtifact(
                    failedJob.getId(), claim.executionId(), "abandoned-" + i + ".pdf", "application/pdf", "PDF",
                    ("abandoned-" + i).getBytes(StandardCharsets.UTF_8));
            finalizer.finalizeFailure(claim, "worker crash", false, false);
            jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '3 hours' WHERE id = ?",
                    staged.getId());
            deletedJobIds.add(failedJob.getId());
        }
        for (int i = 0; i < 6; i++) {
            Job completedJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "multi-ready-" + i));
            ClaimedJob claim = jobClaimService.tryClaimNext((i % 2 == 0 ? worker1 : worker2).getId()).orElseThrow();
            Artifact ready = worker2Service.stageArtifact(
                    completedJob.getId(), claim.executionId(), "expired-" + i + ".pdf", "application/pdf", "PDF",
                    ("expired-" + i).getBytes(StandardCharsets.UTF_8));
            assertThat(finalizer.finalizeSuccess(claim, Map.of()).outcome())
                    .isEqualTo(FinalizationOutcome.COMPLETED);
            jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '35 days' WHERE id = ?",
                    ready.getId());
            deletedJobIds.add(completedJob.getId());
        }

        // Seed 4 old orphan files on sharedVolume (two inside synthetic empty UUID folders)
        FileTime oldTime = FileTime.from(Instant.now().minus(48, ChronoUnit.HOURS));
        List<Path> orphanFiles = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Path orphan = sharedVolume.resolve(UUID.randomUUID() + "/" + UUID.randomUUID() + "/" + UUID.randomUUID() + "/orphan-" + i + ".pdf");
            Files.createDirectories(orphan.getParent());
            Files.writeString(orphan, "orphan-" + i);
            Files.setLastModifiedTime(orphan, oldTime);
            orphanFiles.add(orphan);
        }

        // Worker 1 holds an in-flight staging operation before DB commit while Worker 2 concurrently scans for orphans
        Job inFlightJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "multi-in-flight"));
        ClaimedJob inFlightClaim = jobClaimService.tryClaimNext(worker1.getId()).orElseThrow();
        CountDownLatch inFlightWrittenLatch = new CountDownLatch(1);
        CountDownLatch allowInFlightCommitLatch = new CountDownLatch(1);
        ArtifactRepository pausedRepo = (ArtifactRepository) Proxy.newProxyInstance(
                ArtifactRepository.class.getClassLoader(),
                new Class<?>[]{ArtifactRepository.class},
                (proxy, method, args) -> {
                    if ("saveAndFlush".equals(method.getName())) {
                        inFlightWrittenLatch.countDown();
                        if (!allowInFlightCommitLatch.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting for multi-worker orphan check");
                        }
                    }
                    try {
                        return method.invoke(artifactRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );
        ArtifactService pausedWorker1Service = new ArtifactService(
                pausedRepo, jobRepository, jobExecutionRepository, sharedProps, transactionManager, dataSource);

        List<Integer> stagedCounts = Collections.synchronizedList(new ArrayList<>());
        List<Integer> readyCounts = Collections.synchronizedList(new ArrayList<>());
        List<Integer> orphanCounts = Collections.synchronizedList(new ArrayList<>());

        try (ExecutorService pool = Executors.newFixedThreadPool(3)) {
            Future<Artifact> stagingFuture = pool.submit(() -> pausedWorker1Service.stageArtifact(
                    inFlightJob.getId(), inFlightClaim.executionId(),
                    "in-flight-cross-worker.pdf", "application/pdf", "PDF",
                    "cross-worker-bytes".getBytes(StandardCharsets.UTF_8)));

            try {
                assertThat(inFlightWrittenLatch.await(10, TimeUnit.SECONDS)).isTrue();

                CountDownLatch workersReady = new CountDownLatch(2);
                CountDownLatch startCleanup = new CountDownLatch(1);

                Future<?> w1Future = pool.submit(() -> {
                    workersReady.countDown();
                    startCleanup.await();
                    stagedCounts.add(worker1Service.cleanupAbandonedStagedArtifacts());
                    readyCounts.add(worker1Service.cleanupExpiredReadyArtifacts());
                    orphanCounts.add(worker1Service.cleanupOrphanFiles(Instant.now().plus(1, ChronoUnit.HOURS)));
                    return null;
                });
                Future<?> w2Future = pool.submit(() -> {
                    workersReady.countDown();
                    startCleanup.await();
                    stagedCounts.add(worker2Service.cleanupAbandonedStagedArtifacts());
                    readyCounts.add(worker2Service.cleanupExpiredReadyArtifacts());
                    orphanCounts.add(worker2Service.cleanupOrphanFiles(Instant.now().plus(1, ChronoUnit.HOURS)));
                    return null;
                });

                assertThat(workersReady.await(5, TimeUnit.SECONDS)).isTrue();
                startCleanup.countDown();
                w1Future.get(15, TimeUnit.SECONDS);
                w2Future.get(15, TimeUnit.SECONDS);
            } finally {
                allowInFlightCommitLatch.countDown();
            }

            Artifact committed = stagingFuture.get(10, TimeUnit.SECONDS);
            Path committedPath = sharedVolume.resolve(committed.getStorageKey());
            assertThat(Files.exists(committedPath)).isTrue();
            assertThat(Files.readAllBytes(committedPath))
                    .isEqualTo("cross-worker-bytes".getBytes(StandardCharsets.UTF_8));
        }

        // Across both worker instances, every candidate was cleaned exactly once
        assertThat(stagedCounts.stream().mapToInt(Integer::intValue).sum()).isEqualTo(6);
        assertThat(readyCounts.stream().mapToInt(Integer::intValue).sum()).isEqualTo(6);
        assertThat(orphanCounts.stream().mapToInt(Integer::intValue).sum()).isEqualTo(4);

        // Empty jobId/executionId/stagingId directories from cleaned artifacts and orphans are removed;
        // only the active in-flight job's directory tree remains under sharedVolume.
        for (UUID cleanedJobId : deletedJobIds) {
            assertThat(Files.exists(sharedVolume.resolve(cleanedJobId.toString()))).isFalse();
        }
        for (Path orphan : orphanFiles) {
            assertThat(Files.exists(orphan)).isFalse();
        }
        assertThat(Files.exists(sharedVolume.resolve(inFlightJob.getId().toString()))).isTrue();
    }

    @Test
    void databaseFailureAfterFileDeleteAndCrashAfterDeletingClaimAreRecoverableAndNeverExposeDeleting()
            throws Exception {
        Worker worker = createWorker("artifact-crash-safe-worker");
        Instant expiredCutoff = Instant.now().minus(storageProperties.effectiveReadyRetention());

        // Part A: DB failure in TX 2 after file deletion succeeds -> row stays DELETING (never READY), recovered later
        Job dbFailJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "db-fail-after-unlink", "format", "CSV"));
        ClaimedJob dbFailClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact dbFailArtifact = artifactService.stageArtifact(
                dbFailJob.getId(), dbFailClaim.executionId(), "db-fail.csv", "text/csv", "CSV",
                "k,v\n1,2\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(dbFailClaim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '35 days' WHERE id = ?",
                dbFailArtifact.getId());

        ArtifactRepository failingDeleteRepo = (ArtifactRepository) Proxy.newProxyInstance(
                ArtifactRepository.class.getClassLoader(),
                new Class<?>[]{ArtifactRepository.class},
                (proxy, method, args) -> {
                    if ("deleteDeletingById".equals(method.getName())) {
                        throw new DataIntegrityViolationException("Simulated DB failure after file deletion");
                    }
                    try {
                        return method.invoke(artifactRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );
        ArtifactService failingDbCleanup = new ArtifactService(
                failingDeleteRepo, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource);

        assertThat(failingDbCleanup.cleanupExpiredReadyArtifacts(expiredCutoff, 10)).isZero();
        assertThat(Files.exists(tempArtifactsDir.resolve(dbFailArtifact.getStorageKey()))).isFalse();
        Artifact persistedAfterDbFail = artifactRepository.findById(dbFailArtifact.getId()).orElseThrow();
        assertThat(persistedAfterDbFail.getStatus()).isEqualTo(ArtifactStatus.DELETING);
        assertThat(persistedAfterDbFail.getDeletingStartedAt()).isNotNull();

        mockMvc.perform(get("/api/v1/artifacts/{id}/download", dbFailArtifact.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", dbFailJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));

        // Later recovery reconciles missing file + DELETING row cleanly
        assertThat(artifactService.recoverDeletingArtifacts(Instant.now().plusSeconds(1), 10)).isEqualTo(1);
        assertThat(artifactRepository.findById(dbFailArtifact.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(dbFailJob.getId().toString()))).isFalse();

        // Part B: Process crash right after READY -> DELETING claim commits (before file removal)
        Job crashJob = createQueuedJob(ownerUser.getId(), Map.of("reportType", "crash-after-claim", "format", "CSV"));
        ClaimedJob crashClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact crashArtifact = artifactService.stageArtifact(
                crashJob.getId(), crashClaim.executionId(), "crash.csv", "text/csv", "CSV",
                "k,v\n3,4\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(crashClaim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '35 days' WHERE id = ?",
                crashArtifact.getId());

        ArtifactService crashingWorker = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource) {
            @Override
            protected void deleteFileForCleanup(Path targetPath) {
                // TX 1 must have committed DELETING before filesystem deletion begins
                String currentStatus = jdbcTemplate.queryForObject(
                        "SELECT status FROM artifacts WHERE id = ?", String.class, crashArtifact.getId());
                assertThat(currentStatus).isEqualTo(ArtifactStatus.DELETING.name());
                throw new IllegalStateException("Simulated worker crash after READY -> DELETING commit");
            }
        };

        assertThatThrownBy(() -> crashingWorker.cleanupExpiredReadyArtifacts(expiredCutoff, 10))
                .isInstanceOf(IllegalStateException.class);
        Path crashFilePath = tempArtifactsDir.resolve(crashArtifact.getStorageKey());
        assertThat(Files.exists(crashFilePath)).isTrue();
        Artifact crashedRow = artifactRepository.findById(crashArtifact.getId()).orElseThrow();
        assertThat(crashedRow.getStatus()).isEqualTo(ArtifactStatus.DELETING);
        assertThat(crashedRow.getDeletingStartedAt()).isNotNull();

        mockMvc.perform(get("/api/v1/artifacts/{id}/download", crashArtifact.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/jobs/{jobId}/artifacts", crashJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));

        // Fresh claim is respected within deletingRecoveryTimeout
        assertThat(artifactService.recoverDeletingArtifacts()).isZero();

        // Once stale past deletingRecoveryTimeout, scheduler recovery pass deletes both file and DB record
        jdbcTemplate.update("UPDATE artifacts SET deleting_started_at = clock_timestamp() - INTERVAL '10 minutes' WHERE id = ?",
                crashArtifact.getId());
        cleanupScheduler.cleanupAbandonedStagedArtifacts();
        assertThat(artifactRepository.findById(crashArtifact.getId())).isEmpty();
        assertThat(Files.exists(crashFilePath)).isFalse();
        assertThat(Files.exists(tempArtifactsDir.resolve(crashJob.getId().toString()))).isFalse();
    }

    @Test
    void concurrentCleanupWorkersCannotClaimOrDeleteSameArtifactTwice() throws Exception {
        Worker worker = createWorker("artifact-race-delete-worker");
        Job job = createQueuedJob(ownerUser.getId(), Map.of("reportType", "concurrent-delete-once", "format", "CSV"));
        ClaimedJob claim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact artifact = artifactService.stageArtifact(
                job.getId(), claim.executionId(), "race-once.csv", "text/csv", "CSV",
                "x\n1\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeSuccess(claim, Map.of()).outcome())
                .isEqualTo(FinalizationOutcome.COMPLETED);
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '35 days' WHERE id = ?",
                artifact.getId());

        ArtifactService workerA = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource);
        ArtifactService workerB = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource);
        ArtifactService workerC = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource);
        ArtifactService workerD = new ArtifactService(
                artifactRepository, jobRepository, jobExecutionRepository, storageProperties, transactionManager, dataSource);

        List<ArtifactService> cleanupWorkers = List.of(workerA, workerB, workerC, workerD);
        CountDownLatch ready = new CountDownLatch(cleanupWorkers.size());
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(cleanupWorkers.size())) {
            for (ArtifactService w : cleanupWorkers) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return w.cleanupExpiredReadyArtifacts();
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int totalCleaned = 0;
            for (Future<Integer> future : futures) {
                totalCleaned += future.get(15, TimeUnit.SECONDS);
            }
            assertThat(totalCleaned).isEqualTo(1);
        }

        assertThat(artifactRepository.findById(artifact.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(artifact.getStorageKey()))).isFalse();
        assertThat(Files.exists(tempArtifactsDir.resolve(job.getId().toString()))).isFalse();
    }

    @Test
    void cleanupCannotDeleteArtifactWhileParentJobOrExecutionIsBecomingRunning() throws Exception {
        Worker worker = createWorker("artifact-parent-transition-worker");

        // Race A: Parent job becomes RUNNING inside JobClaimService while cleanup races to claim failed attempt's artifact
        Job jobA = createQueuedJob(ownerUser.getId(), Map.of("reportType", "parent-becoming-running", "format", "CSV"));
        ClaimedJob attempt1 = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        Artifact stagedAttempt1 = artifactService.stageArtifact(
                jobA.getId(), attempt1.executionId(), "attempt1.csv", "text/csv", "CSV",
                "a,b\n1,2\n".getBytes(StandardCharsets.UTF_8));
        assertThat(finalizer.finalizeFailure(attempt1, "transient failure", true, false).outcome())
                .isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
        jdbcTemplate.update("UPDATE jobs SET status = 'QUEUED', next_run_at = NULL WHERE id = ?", jobA.getId());
        jdbcTemplate.update("UPDATE artifacts SET created_at = clock_timestamp() - INTERVAL '3 hours' WHERE id = ?",
                stagedAttempt1.getId());

        CountDownLatch claimLockedJobLatch = new CountDownLatch(1);
        CountDownLatch allowClaimCommitLatch = new CountDownLatch(1);
        JobExecutionRepository pausingExecRepo = (JobExecutionRepository) Proxy.newProxyInstance(
                JobExecutionRepository.class.getClassLoader(),
                new Class<?>[]{JobExecutionRepository.class},
                (proxy, method, args) -> {
                    Object result = method.invoke(jobExecutionRepository, args);
                    if ("saveAndFlush".equals(method.getName())) {
                        claimLockedJobLatch.countDown();
                        if (!allowClaimCommitLatch.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting inside paused JobClaimService");
                        }
                    }
                    return result;
                }
        );
        JobClaimService pausedClaimService = new JobClaimService(
                jobRepository, workerRepository, pausingExecRepo, runWeaveProperties, transactionManager);

        CountDownLatch cleanupAboutToLockJobLatch = new CountDownLatch(1);
        JobRepository raceDetectingJobRepo = (JobRepository) Proxy.newProxyInstance(
                JobRepository.class.getClassLoader(),
                new Class<?>[]{JobRepository.class},
                (proxy, method, args) -> {
                    if ("lockByIdForFinalization".equals(method.getName()) && jobA.getId().equals(args[0])) {
                        cleanupAboutToLockJobLatch.countDown();
                    }
                    try {
                        return method.invoke(jobRepository, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                }
        );
        ArtifactService racingCleanupService = new ArtifactService(
                artifactRepository, raceDetectingJobRepo, jobExecutionRepository,
                storageProperties, transactionManager, dataSource);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<ClaimedJob> claimFuture = pool.submit(() -> pausedClaimService.tryClaimNext(worker.getId()).orElseThrow());
            Future<Integer> cleanupFuture;
            try {
                assertThat(claimLockedJobLatch.await(10, TimeUnit.SECONDS)).isTrue();
                cleanupFuture = pool.submit(() -> racingCleanupService.cleanupAbandonedStagedArtifacts());
                // Guarantee cleanup already fetched candidate(s) and is entering jobs lock before claim commits
                assertThat(cleanupAboutToLockJobLatch.await(10, TimeUnit.SECONDS)).isTrue();
            } finally {
                allowClaimCommitLatch.countDown();
            }

            ClaimedJob claimedAttempt2 = claimFuture.get(10, TimeUnit.SECONDS);
            int cleanedDuringRace = cleanupFuture.get(10, TimeUnit.SECONDS);
            assertThat(claimedAttempt2.jobId()).isEqualTo(jobA.getId());
            assertThat(cleanedDuringRace).isZero();
        }

        assertThat(artifactRepository.findById(stagedAttempt1.getId()))
                .get().extracting(Artifact::getStatus).isEqualTo(ArtifactStatus.STAGED);
        assertThat(Files.exists(tempArtifactsDir.resolve(stagedAttempt1.getStorageKey()))).isTrue();
        jdbcTemplate.update(
                "UPDATE jobs SET status = 'DEAD_LETTER', active_execution_id = NULL, lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL WHERE id = ?",
                jobA.getId());
        jdbcTemplate.update("UPDATE job_executions SET status = 'FAILED' WHERE job_id = ? AND status = 'RUNNING'",
                jobA.getId());
        jdbcTemplate.update("UPDATE workers SET active_jobs = 0 WHERE id = ?", worker.getId());

        // Race B: Cleanup acquires jobs lock first; concurrent JobClaimService (SKIP LOCKED) skips cleanly without deadlock
        CountDownLatch cleanupLockedJobLatch = new CountDownLatch(1);
        CountDownLatch allowCleanupFinishLatch = new CountDownLatch(1);
        ArtifactRepository raceRepo = artifactRepository;
        JobRepository pausedCleanupJobRepo = (JobRepository) Proxy.newProxyInstance(
                JobRepository.class.getClassLoader(),
                new Class<?>[]{JobRepository.class},
                (proxy, method, args) -> {
                    Object res = method.invoke(jobRepository, args);
                    if ("lockByIdForFinalization".equals(method.getName()) && jobA.getId().equals(args[0])) {
                        cleanupLockedJobLatch.countDown();
                        if (!allowCleanupFinishLatch.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting inside paused cleanup");
                        }
                    }
                    return res;
                }
        );
        ArtifactService pausedCleanupService = new ArtifactService(
                raceRepo, pausedCleanupJobRepo, jobExecutionRepository, storageProperties, transactionManager, dataSource);

        // Temporarily make jobA claimable again (QUEUED) while cleanup holds lock on jobA
        jdbcTemplate.update("UPDATE jobs SET status = 'QUEUED', next_run_at = NULL WHERE id = ?", jobA.getId());
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<Integer> cleanupHoldFuture = pool.submit(() -> pausedCleanupService.cleanupAbandonedStagedArtifacts());
            try {
                assertThat(cleanupLockedJobLatch.await(10, TimeUnit.SECONDS)).isTrue();
                // While cleanup holds FOR UPDATE on jobA, JobClaimService must not deadlock or claim jobA mid-cleanup
                assertThat(jobClaimService.tryClaimNext(worker.getId())).isEmpty();
            } finally {
                allowCleanupFinishLatch.countDown();
            }
            assertThat(cleanupHoldFuture.get(10, TimeUnit.SECONDS)).isEqualTo(1);
        }
        assertThat(artifactRepository.findById(stagedAttempt1.getId())).isEmpty();
        assertThat(Files.exists(tempArtifactsDir.resolve(stagedAttempt1.getStorageKey()))).isFalse();
    }

    @Test
    void reportPdfJobWithEmbeddedNewlinesAndLongSingleLineFieldsCompletesOnFirstAttemptAndDownloadsCleanPdf()
            throws Exception {
        Worker worker = createWorker("artifact-pdf-newline-worker");
        Map<String, Object> payload = new java.util.LinkedHashMap<>();
        payload.put("reportType", "daily-reconciliation");
        payload.put("format", "PDF");
        payload.put("title", "Quarter\nEnd\rSettlement\r\nAudit");
        payload.put("companyName", "Run\r\nWeave Enterprise Holdings With An Extraordinarily Long Corporate Division Name Inc");
        payload.put("confidentiality", "STRICTLY\nCONFIDENTIAL\r\nINTERNAL_AUDIT");
        payload.put("metadata", Map.of("Cost\nCenter", "EU-42", "Audit\rWindow", "Q4"));
        payload.put("executiveSummary", "Summary paragraph line 1\nSummary paragraph line 2");
        payload.put("sections", List.of(
                Map.of(
                        "name", "Key Metrics",
                        "type", "METRICS",
                        "metrics", List.of(
                                Map.of("label", "Gross\nVolume", "value", "1.25M\r\n", "unit", "EUR\n", "status", "On\tTrack")
                        )
                ),
                Map.of(
                        "name", "Ledger Details",
                        "type", "TABLE",
                        "columns", List.of("Account", "Notes"),
                        "rows", List.of(
                                List.of("ACC-01", "Multiline\ncell note\r\nretained cleanly")
                        )
                )
        ));

        Job job = createQueuedJob(ownerUser.getId(), payload);
        ClaimedJob claimed = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult finalized = jobExecutionRunner.execute(claimed);

        assertThat(finalized.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        Job reloaded = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(reloaded.getStatus()).isEqualTo(JobStatus.COMPLETED);
        assertThat(reloaded.getRetryCount()).isEqualTo(0);

        List<Artifact> readyArtifacts = artifactRepository.findByJobIdAndStatusOrderByCreatedAtDesc(
                job.getId(), ArtifactStatus.READY);
        assertThat(readyArtifacts).hasSize(1);

        byte[] downloaded = mockMvc.perform(get("/api/v1/artifacts/" + readyArtifacts.getFirst().getId() + "/download")
                        .header("Authorization", ownerAuth))
                .andExpect(status().isOk())
                .andExpect(header().string("Content-Type", "application/pdf"))
                .andReturn()
                .getResponse()
                .getContentAsByteArray();

        assertThat(new String(downloaded, 0, 5, StandardCharsets.US_ASCII)).isEqualTo("%PDF-");
        try (var pdfDoc = org.apache.pdfbox.Loader.loadPDF(downloaded)) {
            assertThat(pdfDoc.getDocumentInformation().getTitle()).isEqualTo("Quarter End Settlement Audit");
            String text = new org.apache.pdfbox.text.PDFTextStripper().getText(pdfDoc);
            assertThat(text).contains("Multiline");
            assertThat(text).contains("cell note");
            assertThat(text).contains("retained cleanly");
        }
    }

    private User saveUser(String email, Role role) {
        User u = new User();
        u.setEmail(email);
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Artifact Tester");
        u.setRole(role);
        return userRepository.save(u);
    }

    private Worker createWorker(String id) {
        Worker w = new Worker();
        w.setId(id);
        w.setHostname("localhost");
        w.setStatus(WorkerStatus.ACTIVE);
        w.setMaxConcurrency(10);
        w.setActiveJobs(0);
        return workerRepository.save(w);
    }

    private Job createQueuedJob(UUID createdBy, Map<String, Object> payload) {
        return createQueuedJob(createdBy, JobType.REPORT_GENERATION, payload);
    }

    private Job createQueuedJob(UUID createdBy, JobType jobType, Map<String, Object> payload) {
        Job job = new Job();
        job.setCreatedBy(createdBy);
        job.setName("artifact-job-" + UUID.randomUUID());
        job.setJobType(jobType);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setPayload(payload);
        return jobRepository.save(job);
    }
}
