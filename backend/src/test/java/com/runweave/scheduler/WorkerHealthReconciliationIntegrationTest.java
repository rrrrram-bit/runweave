package com.runweave.scheduler;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRepository;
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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("scheduler")
class WorkerHealthReconciliationIntegrationTest {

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
        registry.add("runweave.worker.heartbeat-ttl-seconds", () -> 30);
        registry.add("runweave.scheduler.reconcile-interval-ms", () -> 150);
        registry.add("runweave.scheduler.initial-delay-ms", () -> 50);
        registry.add("runweave.scheduler.promote-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.reaper-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.outbox-poll-interval-ms", () -> 600_000);
    }

    @MockitoSpyBean
    private WorkerHealthReconciliationService reconciliationService;

    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private UserRepository userRepository;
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
        jdbcTemplate.execute("DELETE FROM workers");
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
    void marksStaleActiveAndDrainingWorkersOfflineWhileKeepingHealthyWorkersUnchanged() {
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        String staleActive = insertWorker(WorkerStatus.ACTIVE, 10, 0, dbNow.minusSeconds(60));
        String staleDraining = insertWorker(WorkerStatus.DRAINING, 10, 0, dbNow.minusSeconds(45));
        String healthyActive = insertWorker(WorkerStatus.ACTIVE, 10, 0, dbNow.minusSeconds(5));
        String healthyDraining = insertWorker(WorkerStatus.DRAINING, 10, 0, dbNow.minusSeconds(5));

        reconciliationService.reconcileWorkerHealth();

        assertThat(workerRepository.findById(staleActive).orElseThrow().getStatus())
                .isEqualTo(WorkerStatus.OFFLINE);
        assertThat(workerRepository.findById(staleDraining).orElseThrow().getStatus())
                .isEqualTo(WorkerStatus.OFFLINE);
        assertThat(workerRepository.findById(healthyActive).orElseThrow().getStatus())
                .isEqualTo(WorkerStatus.ACTIVE);
        assertThat(workerRepository.findById(healthyDraining).orElseThrow().getStatus())
                .isEqualTo(WorkerStatus.DRAINING);
    }

    @Test
    void retainsActiveJobsWhenOfflineWorkerHasRunningExecutionAndResetsWhenOrphaned() {
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        String workerWithRunning = insertWorker(WorkerStatus.ACTIVE, 10, 1, dbNow.minusSeconds(60));
        String workerOrphaned = insertWorker(WorkerStatus.OFFLINE, 10, 3, dbNow.minusSeconds(60));

        Job runningJob = new Job();
        runningJob.setCreatedBy(testUser.getId());
        runningJob.setName("Running Job");
        runningJob.setJobType(JobType.DATA_SYNC);
        runningJob.setPriority(JobPriority.NORMAL);
        runningJob.setStatus(JobStatus.RUNNING);
        runningJob.setScheduleType(ScheduleType.IMMEDIATE);
        runningJob.setPayload(Map.of());
        runningJob = jobRepository.save(runningJob);

        JobExecution runningExec = new JobExecution();
        runningExec.setId(UUID.randomUUID());
        runningExec.setJobId(runningJob.getId());
        runningExec.setWorkerId(workerWithRunning);
        runningExec.setLeaseEpoch(1L);
        runningExec.setAttemptNumber(1);
        runningExec.setStatus(ExecutionStatus.RUNNING);
        executionRepository.save(runningExec);

        reconciliationService.reconcileWorkerHealth();

        Worker updatedWithRunning = workerRepository.findById(workerWithRunning).orElseThrow();
        assertThat(updatedWithRunning.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        assertThat(updatedWithRunning.getActiveJobs()).isEqualTo(1);

        Worker updatedOrphaned = workerRepository.findById(workerOrphaned).orElseThrow();
        assertThat(updatedOrphaned.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        assertThat(updatedOrphaned.getActiveJobs()).isZero();
    }

    @Test
    void fleetSummaryExcludesStaleWorkersFromActiveCapacityAfterReconciliation() {
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        insertWorker(WorkerStatus.ACTIVE, 50, 0, dbNow.minusSeconds(60));
        insertWorker(WorkerStatus.ACTIVE, 50, 2, dbNow.minusSeconds(5));

        reconciliationService.reconcileWorkerHealth();

        long activeWorkers = 0;
        long activeCapacity = 0;
        long offlineWorkers = 0;
        for (Object[] row : workerRepository.summarizeFleetByStatus()) {
            WorkerStatus status = (WorkerStatus) row[0];
            long count = ((Number) row[1]).longValue();
            long capacity = ((Number) row[2]).longValue();
            if (status == WorkerStatus.ACTIVE) {
                activeWorkers = count;
                activeCapacity = capacity;
            } else if (status == WorkerStatus.OFFLINE) {
                offlineWorkers = count;
            }
        }

        assertThat(activeWorkers).isEqualTo(1);
        assertThat(activeCapacity).isEqualTo(50);
        assertThat(offlineWorkers).isEqualTo(1);
    }

    @Test
    void schedulerAutomaticallyInvokesWorkerHealthReconciliation() throws InterruptedException {
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        String staleWorker = insertWorker(WorkerStatus.ACTIVE, 50, 0, dbNow.minusSeconds(60));

        Instant deadline = Instant.now().plus(Duration.ofSeconds(5));
        WorkerStatus observed = WorkerStatus.ACTIVE;
        while (Instant.now().isBefore(deadline)) {
            observed = workerRepository.findById(staleWorker).orElseThrow().getStatus();
            if (observed == WorkerStatus.OFFLINE) {
                break;
            }
            Thread.sleep(50);
        }

        assertThat(observed).isEqualTo(WorkerStatus.OFFLINE);
        verify(reconciliationService, atLeastOnce()).reconcileWorkerHealth();
    }

    private String insertWorker(WorkerStatus status, int maxConcurrency, int activeJobs, Instant lastHeartbeatAt) {
        String id = "reconcile-w-" + UUID.randomUUID();
        jdbcTemplate.update(
                """
                INSERT INTO workers (id, hostname, status, max_concurrency, active_jobs, last_heartbeat_at, registered_at)
                VALUES (?, 'localhost', ?, ?, ?, ?, ?)
                """,
                id,
                status.name(),
                maxConcurrency,
                activeJobs,
                Timestamp.from(lastHeartbeatAt),
                Timestamp.from(lastHeartbeatAt)
        );
        return id;
    }
}
