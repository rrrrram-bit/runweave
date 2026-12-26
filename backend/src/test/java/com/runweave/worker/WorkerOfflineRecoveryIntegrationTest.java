package com.runweave.worker;

import com.runweave.RunWeaveApplication;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.scheduler.DelayedJobPromotionService;
import com.runweave.scheduler.LeaseReaperService;
import com.runweave.scheduler.WorkerHealthReconciliationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class WorkerOfflineRecoveryIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUpJdbc() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        jdbcTemplate = new JdbcTemplate(ds);
    }

    @Test
    void expiredHeartbeatMarkedOfflineBySchedulerTriggersControlledShutdownAndAllowsFreshReplacementWorker()
            throws Exception {
        ConfigurableApplicationContext worker1Ctx = startWorkerContext(false);
        ConfigurableApplicationContext schedulerCtx = startSchedulerContext();
        ConfigurableApplicationContext worker2Ctx = null;
        try {
            WorkerRegistrationService reg1 = worker1Ctx.getBean(WorkerRegistrationService.class);
            WorkerRepository workerRepo1 = worker1Ctx.getBean(WorkerRepository.class);
            JobClaimService claimService1 = worker1Ctx.getBean(JobClaimService.class);
            JobExecutionFinalizer finalizer1 = worker1Ctx.getBean(JobExecutionFinalizer.class);
            String worker1Id = reg1.getWorkerId();

            int port1 = worker1Ctx.getEnvironment().getProperty("local.server.port", Integer.class, 0);
            assertThat(port1).isPositive();
            assertThat(fetchHealthStatus(port1)).isEqualTo(200);

            User user = seedUser(worker1Ctx.getBean(UserRepository.class));
            Job job = seedQueuedJob(worker1Ctx.getBean(JobRepository.class), user.getId(), "offline-recovery-job");

            ClaimedJob staleClaim = claimService1.tryClaimNext(worker1Id).orElseThrow();
            assertThat(staleClaim.jobId()).isEqualTo(job.getId());

            // Simulate worker heartbeat expiration and lease expiration past TTL
            jdbcTemplate.update(
                    "UPDATE workers SET last_heartbeat_at = clock_timestamp() - interval '45 seconds' WHERE id = ?",
                    worker1Id);
            jdbcTemplate.update(
                    "UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '15 seconds' WHERE id = ?",
                    job.getId());

            // Scheduler marks stale worker OFFLINE and reclaims the expired lease
            schedulerCtx.getBean(WorkerHealthReconciliationService.class).reconcileWorkerHealth();
            Worker offlineWorker = workerRepo1.findById(worker1Id).orElseThrow();
            assertThat(offlineWorker.getStatus()).isEqualTo(WorkerStatus.OFFLINE);

            // Healthcheck must immediately report DOWN when worker is OFFLINE / stale
            assertThat(fetchHealthStatus(port1)).isEqualTo(503);

            schedulerCtx.getBean(LeaseReaperService.class).reapExpiredLeases();
            jdbcTemplate.update("UPDATE jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = ?",
                    job.getId());
            schedulerCtx.getBean(DelayedJobPromotionService.class).promoteDueJobsBatch(50);

            // Stale execution on worker 1 cannot finalize after lease expiry/reclamation
            FinalizationResult staleFinalization = finalizer1.finalizeSuccess(staleClaim, Map.of("stale", true));
            assertThat(staleFinalization.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);

            // Worker detects its OFFLINE state, refuses reactivation, and closes cleanly
            reg1.sendHeartbeat();
            assertThat(reg1.isOfflineDetected()).isTrue();
            assertThat(reg1.isRegistered()).isFalse();

            Worker afterDetection = workerRepo1.findById(worker1Id).orElseThrow();
            assertThat(afterDetection.getStatus()).isEqualTo(WorkerStatus.OFFLINE);

            awaitContextClosed(worker1Ctx, Duration.ofSeconds(10));

            // Orchestrator restarts a fresh worker container with a new worker identity
            worker2Ctx = startWorkerContext(true);
            WorkerRegistrationService reg2 = worker2Ctx.getBean(WorkerRegistrationService.class);
            String worker2Id = reg2.getWorkerId();
            assertThat(worker2Id).isNotEqualTo(worker1Id);

            int port2 = worker2Ctx.getEnvironment().getProperty("local.server.port", Integer.class, 0);
            assertThat(fetchHealthStatus(port2)).isEqualTo(200);

            JobRepository jobRepo2 = worker2Ctx.getBean(JobRepository.class);
            awaitJobStatus(jobRepo2, job.getId(), JobStatus.COMPLETED, Duration.ofSeconds(15));
        } finally {
            closeQuietly(worker2Ctx);
            closeQuietly(schedulerCtx);
            closeQuietly(worker1Ctx);
        }
    }

    @Test
    void gracefulDrainingShutdownPreservesDrainingHeartbeatsAndCompletesWithoutOfflineAlarm() throws Exception {
        ConfigurableApplicationContext workerCtx = startWorkerContext(false);
        try {
            WorkerRegistrationService reg = workerCtx.getBean(WorkerRegistrationService.class);
            WorkerRepository workerRepo = workerCtx.getBean(WorkerRepository.class);
            JobClaimService claimService = workerCtx.getBean(JobClaimService.class);
            JobExecutionFinalizer finalizer = workerCtx.getBean(JobExecutionFinalizer.class);
            String workerId = reg.getWorkerId();

            User user = seedUser(workerCtx.getBean(UserRepository.class));
            Job job = seedQueuedJob(workerCtx.getBean(JobRepository.class), user.getId(), "draining-job");
            ClaimedJob claim = claimService.tryClaimNext(workerId).orElseThrow();

            // Simulate graceful DRAINING while an execution is still active
            int port = workerCtx.getEnvironment().getProperty("local.server.port", Integer.class, 0);
            reg.stop();
            Worker draining = workerRepo.findById(workerId).orElseThrow();
            assertThat(draining.getStatus()).isEqualTo(WorkerStatus.DRAINING);
            assertThat(draining.getActiveJobs()).isEqualTo(1);
            assertThat(fetchHealthStatus(port)).isEqualTo(503);

            reg.sendHeartbeat();
            assertThat(reg.isOfflineDetected()).isFalse();
            assertThat(workerRepo.findById(workerId).orElseThrow().getStatus()).isEqualTo(WorkerStatus.DRAINING);

            FinalizationResult finalized = finalizer.finalizeSuccess(claim, Map.of("recordsProcessed", 5));
            assertThat(finalized.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

            assertThat(reg.markOfflineIfIdle()).isTrue();
            assertThat(workerRepo.findById(workerId).orElseThrow().getStatus()).isEqualTo(WorkerStatus.OFFLINE);

            // Heartbeats arriving after clean OFFLINE transition during shutdown must not raise unexpected alarm
            reg.sendHeartbeat();
            assertThat(reg.isOfflineDetected()).isFalse();
        } finally {
            closeQuietly(workerCtx);
        }
    }

    private ConfigurableApplicationContext startWorkerContext(boolean enablePolling) {
        return new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("worker")
                .web(WebApplicationType.SERVLET)
                .run(
                        "--server.port=0",
                        "--spring.main.web-application-type=servlet",
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.data.redis.host=" + redis.getHost(),
                        "--spring.data.redis.port=" + redis.getMappedPort(6379),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef",
                        "--runweave.worker.heartbeat-interval-ms=10000",
                        "--runweave.worker.heartbeat-initial-delay-ms=600000",
                        "--runweave.worker.heartbeat-ttl-seconds=30",
                        "--runweave.worker.poll-initial-delay-ms=" + (enablePolling ? "0" : "600000")
                );
    }

    private ConfigurableApplicationContext startSchedulerContext() {
        return new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("scheduler")
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.data.redis.host=" + redis.getHost(),
                        "--spring.data.redis.port=" + redis.getMappedPort(6379),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef",
                        "--runweave.scheduler.initial-delay-ms=600000"
                );
    }

    private static int fetchHealthStatus(int port) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/actuator/health"))
                .GET()
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    private static void awaitContextClosed(ConfigurableApplicationContext ctx, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (ctx.isActive() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertThat(ctx.isActive()).isFalse();
    }

    private static void awaitJobStatus(JobRepository repo, UUID jobId, JobStatus expected, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Job job = repo.findById(jobId).orElseThrow();
            if (job.getStatus() == expected) {
                return;
            }
            Thread.sleep(50);
        }
        assertThat(repo.findById(jobId).orElseThrow().getStatus()).isEqualTo(expected);
    }

    private static User seedUser(UserRepository userRepository) {
        User user = new User();
        user.setEmail("recovery-" + UUID.randomUUID() + "@runweave.io");
        user.setFullName("Recovery Test User");
        user.setPasswordHash("hashed");
        user.setRole(Role.USER);
        return userRepository.save(user);
    }

    private static Job seedQueuedJob(JobRepository jobRepository, UUID createdBy, String name) {
        Job job = new Job();
        job.setName(name);
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setStatus(JobStatus.QUEUED);
        job.setMaxRetries(2);
        job.setRetryCount(0);
        job.setTimeoutMs(30_000);
        job.setPayload(Map.of(
                "source", "crm-db",
                "destination", "warehouse",
                "recordCount", 5,
                "simulateStepDelayMs", 5));
        job.setCreatedBy(createdBy);
        return jobRepository.save(job);
    }

    private static void closeQuietly(ConfigurableApplicationContext ctx) {
        if (ctx != null && ctx.isActive()) {
            ctx.close();
        }
    }
}
