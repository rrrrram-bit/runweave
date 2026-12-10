package com.runweave.dashboard;

import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.MisfirePolicy;
import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.JobSchedule;
import com.runweave.job.JobScheduleRepository;
import com.runweave.worker.WorkerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.allOf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class DashboardSummaryIntegrationTest {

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

    @Autowired private MockMvc mockMvc;
    @Autowired private JwtService jwtService;
    @Autowired private UserRepository userRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobScheduleRepository scheduleRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User userA;
    private User userB;
    private User adminUser;
    private String tokenA;
    private String tokenB;
    private String adminToken;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM job_schedules");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");

        userA = saveUser("dash-a-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        userB = saveUser("dash-b-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminUser = saveUser("dash-admin-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);

        tokenA = "Bearer " + jwtService.generateAccessToken(userA);
        tokenB = "Bearer " + jwtService.generateAccessToken(userB);
        adminToken = "Bearer " + jwtService.generateAccessToken(adminUser);
    }

    @Test
    void enforcesAuthorizationAndHandlesEmptyStates() throws Exception {
        // Unauthenticated -> 401
        mockMvc.perform(get("/api/v1/dashboard/summary"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/admin/dashboard/summary"))
                .andExpect(status().isUnauthorized());

        // USER forbidden on admin dashboard -> 403
        mockMvc.perform(get("/api/v1/admin/dashboard/summary")
                        .header(HttpHeaders.AUTHORIZATION, tokenA))
                .andExpect(status().isForbidden());

        // Empty user dashboard -> all zeros
        mockMvc.perform(get("/api/v1/dashboard/summary")
                        .header(HttpHeaders.AUTHORIZATION, tokenA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalJobs").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.QUEUED").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.RUNNING").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.RETRY_SCHEDULED").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.COMPLETED").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.DEAD_LETTER").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.CANCELLED").value(0))
                .andExpect(jsonPath("$.activeSchedules").value(0))
                .andExpect(jsonPath("$.totalSchedules").value(0));

        // Empty admin dashboard -> all zeros
        mockMvc.perform(get("/api/v1/admin/dashboard/summary")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalJobs").value(0))
                .andExpect(jsonPath("$.activeSchedules").value(0))
                .andExpect(jsonPath("$.workers.activeWorkers").value(0))
                .andExpect(jsonPath("$.workers.drainingWorkers").value(0))
                .andExpect(jsonPath("$.workers.offlineWorkers").value(0))
                .andExpect(jsonPath("$.workers.activeWorkerCapacity").value(0))
                .andExpect(jsonPath("$.workers.activeWorkerJobs").value(0))
                .andExpect(jsonPath("$.workers.availableCapacity").value(0))
                .andExpect(jsonPath("$.workers.drainingWorkerJobs").value(0))
                .andExpect(jsonPath("$.workers.offlineWorkerJobs").value(0))
                .andExpect(jsonPath("$.outbox.countsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.outbox.countsByStatus.PROCESSING").value(0))
                .andExpect(jsonPath("$.outbox.countsByStatus.PUBLISHED").value(0))
                .andExpect(jsonPath("$.outbox.countsByStatus.FAILED").value(0))
                .andExpect(jsonPath("$.outbox.oldestPendingAgeSeconds").value(0))
                .andExpect(jsonPath("$.unresolvedDlqCount").value(0));
    }

    @Test
    void userDashboardStrictlyIsolatesResourcesForBothUserAndAdmin() throws Exception {
        createJob(userA.getId(), JobStatus.QUEUED);
        createJob(userA.getId(), JobStatus.RUNNING);
        createJob(userA.getId(), JobStatus.COMPLETED);
        createSchedule(userA.getId(), true);
        createSchedule(userA.getId(), false);

        createJob(userB.getId(), JobStatus.DEAD_LETTER);
        createJob(userB.getId(), JobStatus.COMPLETED);
        createSchedule(userB.getId(), true);

        createJob(adminUser.getId(), JobStatus.PENDING);

        // User A sees only User A's 3 jobs and 2 schedules (even if userId query param is passed)
        mockMvc.perform(get("/api/v1/dashboard/summary")
                        .param("userId", userB.getId().toString())
                        .header(HttpHeaders.AUTHORIZATION, tokenA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalJobs").value(3))
                .andExpect(jsonPath("$.jobCountsByStatus.QUEUED").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.RUNNING").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.COMPLETED").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.DEAD_LETTER").value(0))
                .andExpect(jsonPath("$.jobCountsByStatus.PENDING").value(0))
                .andExpect(jsonPath("$.activeSchedules").value(1))
                .andExpect(jsonPath("$.totalSchedules").value(2));

        // User B sees only User B's 2 jobs and 1 schedule
        mockMvc.perform(get("/api/v1/dashboard/summary")
                        .header(HttpHeaders.AUTHORIZATION, tokenB))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalJobs").value(2))
                .andExpect(jsonPath("$.jobCountsByStatus.DEAD_LETTER").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.COMPLETED").value(1))
                .andExpect(jsonPath("$.activeSchedules").value(1))
                .andExpect(jsonPath("$.totalSchedules").value(1));

        // Admin on /dashboard/summary sees only Admin's own 1 job and 0 schedules
        mockMvc.perform(get("/api/v1/dashboard/summary")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalJobs").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.PENDING").value(1))
                .andExpect(jsonPath("$.activeSchedules").value(0))
                .andExpect(jsonPath("$.totalSchedules").value(0));
    }

    @Test
    void adminDashboardAggregatesGlobalJobsSchedulesWorkersOutboxAndDlq() throws Exception {
        // Jobs across multiple users & statuses
        createJob(userA.getId(), JobStatus.PENDING);
        createJob(userA.getId(), JobStatus.QUEUED);
        createJob(userB.getId(), JobStatus.RUNNING);
        createJob(userB.getId(), JobStatus.RETRY_SCHEDULED);
        createJob(adminUser.getId(), JobStatus.COMPLETED);
        Job dlqJob = createJob(userB.getId(), JobStatus.DEAD_LETTER);
        createJob(userA.getId(), JobStatus.CANCELLED);

        createSchedule(userA.getId(), true);
        createSchedule(userB.getId(), true);
        createSchedule(userB.getId(), false);

        // Workers: 2 ACTIVE (cap 10/4, jobs 3/1 -> available 7+3=10), 1 DRAINING (cap 8, jobs 2), 1 OFFLINE (cap 6, jobs 1)
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        insertWorker("w-act-1", WorkerStatus.ACTIVE, 10, 3, dbNow);
        insertWorker("w-act-2", WorkerStatus.ACTIVE, 4, 1, dbNow);
        insertWorker("w-drain-1", WorkerStatus.DRAINING, 8, 2, dbNow);
        insertWorker("w-off-1", WorkerStatus.OFFLINE, 6, 1, dbNow);

        // Outbox events: 2 PENDING (oldest 90s ago, newer 15s ago), 1 PROCESSING, 1 PUBLISHED, 1 FAILED
        insertOutbox(dlqJob.getId(), OutboxStatus.PENDING, dbNow.minusSeconds(90));
        insertOutbox(dlqJob.getId(), OutboxStatus.PENDING, dbNow.minusSeconds(15));
        insertOutbox(dlqJob.getId(), OutboxStatus.PROCESSING, dbNow.minusSeconds(200));
        insertOutbox(dlqJob.getId(), OutboxStatus.PUBLISHED, dbNow.minusSeconds(300));
        insertOutbox(dlqJob.getId(), OutboxStatus.FAILED, dbNow.minusSeconds(400));

        // DLQ: 1 unresolved, 1 resolved
        insertDlq(dlqJob.getId(), null, dbNow.minusSeconds(30));
        insertDlq(dlqJob.getId(), dbNow.minusSeconds(10), dbNow.minusSeconds(500));

        mockMvc.perform(get("/api/v1/admin/dashboard/summary")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalJobs").value(7))
                .andExpect(jsonPath("$.jobCountsByStatus.PENDING").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.QUEUED").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.RUNNING").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.RETRY_SCHEDULED").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.COMPLETED").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.DEAD_LETTER").value(1))
                .andExpect(jsonPath("$.jobCountsByStatus.CANCELLED").value(1))
                .andExpect(jsonPath("$.activeSchedules").value(2))
                .andExpect(jsonPath("$.workers.activeWorkers").value(2))
                .andExpect(jsonPath("$.workers.drainingWorkers").value(1))
                .andExpect(jsonPath("$.workers.offlineWorkers").value(1))
                .andExpect(jsonPath("$.workers.activeWorkerCapacity").value(14))
                .andExpect(jsonPath("$.workers.activeWorkerJobs").value(4))
                .andExpect(jsonPath("$.workers.availableCapacity").value(10))
                .andExpect(jsonPath("$.workers.drainingWorkerJobs").value(2))
                .andExpect(jsonPath("$.workers.offlineWorkerJobs").value(1))
                .andExpect(jsonPath("$.outbox.countsByStatus.PENDING").value(2))
                .andExpect(jsonPath("$.outbox.countsByStatus.PROCESSING").value(1))
                .andExpect(jsonPath("$.outbox.countsByStatus.PUBLISHED").value(1))
                .andExpect(jsonPath("$.outbox.countsByStatus.FAILED").value(1))
                .andExpect(jsonPath("$.outbox.oldestPendingAgeSeconds",
                        allOf(greaterThanOrEqualTo(85), lessThanOrEqualTo(120))))
                .andExpect(jsonPath("$.unresolvedDlqCount").value(1));
    }

    private User saveUser(String email, Role role) {
        User u = new User();
        u.setEmail(email);
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Tester");
        u.setRole(role);
        return userRepository.save(u);
    }

    private Job createJob(UUID userId, JobStatus status) {
        Job job = new Job();
        job.setCreatedBy(userId);
        job.setName("Dash Job " + status);
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(status);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(3);
        job.setRetryCount(0);
        job.setInitialBackoffMs(1000L);
        job.setBackoffMultiplier(2.0);
        job.setTimeoutMs(10_000L);
        job.setPayload(Map.of("source", "a", "destination", "b"));
        return jobRepository.save(job);
    }

    private void createSchedule(UUID userId, boolean active) {
        JobSchedule schedule = new JobSchedule();
        schedule.setCreatedBy(userId);
        schedule.setName("Dash Schedule " + UUID.randomUUID());
        schedule.setJobType(JobType.DATA_SYNC);
        schedule.setPriority(JobPriority.NORMAL);
        schedule.setCronExpression("0 */5 * * * *");
        schedule.setTimezone("UTC");
        schedule.setMisfirePolicy(MisfirePolicy.SKIP);
        schedule.setMaxRetries(3);
        schedule.setTimeoutMs(10_000L);
        schedule.setPayload(Map.of("source", "a", "destination", "b"));
        schedule.setActive(active);
        schedule.setNextRunAt(Instant.now().plusSeconds(300));
        scheduleRepository.save(schedule);
    }

    private void insertWorker(
            String id,
            WorkerStatus status,
            int maxConcurrency,
            int activeJobs,
            Instant timestamp
    ) {
        jdbcTemplate.update("""
                INSERT INTO workers (id, hostname, status, max_concurrency, active_jobs, version, last_heartbeat_at, registered_at)
                VALUES (?, 'host', ?, ?, ?, '1.0.0', ?, ?)
                """,
                id, status.name(), maxConcurrency, activeJobs, Timestamp.from(timestamp), Timestamp.from(timestamp));
    }

    private void insertOutbox(UUID aggregateId, OutboxStatus status, Instant createdAt) {
        jdbcTemplate.update("""
                INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, status, retry_count, max_retries, next_attempt_at, created_at)
                VALUES (?, 'JOB', ?, 'JOB_ENQUEUE', '{}'::jsonb, ?, 0, 10, ?, ?)
                """,
                UUID.randomUUID(), aggregateId, status.name(), Timestamp.from(createdAt), Timestamp.from(createdAt));
    }

    private void insertDlq(UUID jobId, Instant reprocessedAt, Instant failedAt) {
        jdbcTemplate.update("""
                INSERT INTO dead_letter_jobs (id, job_id, job_snapshot, failure_reason, total_attempts, failed_at, reprocessed_at)
                VALUES (?, ?, '{}'::jsonb, 'failed', 3, ?, ?)
                """,
                UUID.randomUUID(), jobId, Timestamp.from(failedAt),
                reprocessedAt != null ? Timestamp.from(reprocessedAt) : null);
    }
}
