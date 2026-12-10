package com.runweave.monitoring;

import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.dlq.DeadLetterJob;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.scheduler.OutboxDispatcher;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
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
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.scheduler.initial-delay-ms=600000",
        "runweave.worker.heartbeat-initial-delay-ms=600000",
        "runweave.worker.poll-initial-delay-ms=600000"
})
@AutoConfigureMockMvc
@AutoConfigureObservability
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class ObservabilityApiIntegrationTest {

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
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private DeadLetterJobRepository dlqRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private OutboxDispatcher outboxDispatcher;
    @Autowired private MeterRegistry meterRegistry;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User adminUser;
    private User regularUser;
    private String adminToken;
    private String userToken;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");

        adminUser = saveUser("admin-obs-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);
        regularUser = saveUser("user-obs-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminToken = "Bearer " + jwtService.generateAccessToken(adminUser);
        userToken = "Bearer " + jwtService.generateAccessToken(regularUser);
    }

    @Test
    void enforcesActuatorHealthInfoAndMetricsAuthorization() throws Exception {
        // Health summary is public, details hidden from unauthenticated & USER
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        mockMvc.perform(get("/actuator/health")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        // ADMIN sees component details
        mockMvc.perform(get("/actuator/health")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components.db.status").value("UP"))
                .andExpect(jsonPath("$.components.redis.status").value("UP"));

        // Liveness and readiness probes are public and do not leak details
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        mockMvc.perform(get("/actuator/health/readiness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        // Info is public with only safe build metadata
        MvcResult infoResult = mockMvc.perform(get("/actuator/info"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.build.artifact").value("runweave-backend"))
                .andExpect(jsonPath("$.build.version").isNotEmpty())
                .andReturn();
        String infoBody = infoResult.getResponse().getContentAsString();
        assertThat(infoBody).doesNotContain("runweave_dev_password");
        assertThat(infoBody).doesNotContain("0123456789abcdef");

        // Metrics & Prometheus require ADMIN (401 unauthenticated, 403 USER, 200 ADMIN)
        mockMvc.perform(get("/actuator/metrics"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/metrics")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/actuator/metrics")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk());

        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/prometheus")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/actuator/prometheus")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk());
    }

    @Test
    void exportsAccurateRunWeaveMetricsWithoutSensitiveData() throws Exception {
        Instant now = Instant.now();
        Instant oldPendingTime = now.minusSeconds(45);

        // Seed outbox events across statuses
        OutboxEvent pendingOld = saveOutboxEvent(OutboxStatus.PENDING, "JOB_ENQUEUE_READY", oldPendingTime, Map.of("jobId", UUID.randomUUID().toString(), "priority", "HIGH"));
        saveOutboxEvent(OutboxStatus.PROCESSING, "JOB_ENQUEUE_READY", now.minusSeconds(5), Map.of("jobId", UUID.randomUUID().toString(), "priority", "NORMAL"));
        saveOutboxEvent(OutboxStatus.PUBLISHED, "JOB_ENQUEUE_READY", now.minusSeconds(10), Map.of("jobId", UUID.randomUUID().toString(), "priority", "LOW"));
        saveOutboxEvent(OutboxStatus.FAILED, "JOB_ENQUEUE_READY", now.minusSeconds(20), Map.of("jobId", UUID.randomUUID().toString(), "priority", "HIGH"));

        // Seed DLQ entries (1 unresolved, 1 resolved)
        Job dlqJob1 = saveJob("obs-dlq-1");
        Job dlqJob2 = saveJob("obs-dlq-2");
        saveDlqEntry(dlqJob1, null);
        saveDlqEntry(dlqJob2, now);

        // Seed workers (ACTIVE: max 20, active 4 => 16 available; DRAINING: max 10, active 2 => 0 available)
        String activeWorkerId = "obs-worker-active-" + UUID.randomUUID();
        String drainingWorkerId = "obs-worker-draining-" + UUID.randomUUID();
        saveWorker(activeWorkerId, WorkerStatus.ACTIVE, 20, 4);
        saveWorker(drainingWorkerId, WorkerStatus.DRAINING, 10, 2);

        // Verify gauges via MeterRegistry
        assertThat(meterRegistry.get("runweave.outbox.events").tag("status", "PENDING").gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get("runweave.outbox.events").tag("status", "PROCESSING").gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get("runweave.outbox.events").tag("status", "PUBLISHED").gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get("runweave.outbox.events").tag("status", "FAILED").gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get("runweave.outbox.oldest.pending.age").gauge().value()).isGreaterThanOrEqualTo(40.0);
        assertThat(meterRegistry.get("runweave.dlq.unresolved").gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get("runweave.worker.capacity.available").gauge().value()).isEqualTo(16.0);
        assertThat(meterRegistry.get("runweave.worker.active.jobs").gauge().value()).isEqualTo(6.0);

        // Exercise a failed dispatch path (invalid eventType -> publishToRedis throws -> markFailedAttempt updates 1 row)
        Counter failureCounter = meterRegistry.get("runweave.outbox.dispatch.failures").counter();
        double beforeFailures = failureCounter.count();

        // Remove the healthy pending event so dispatchPendingEvents picks up only the failing event
        outboxEventRepository.deleteById(pendingOld.getId());
        saveOutboxEvent(OutboxStatus.PENDING, "UNSUPPORTED_EVENT_TYPE", now.minusSeconds(2), Map.of("jobId", UUID.randomUUID().toString()));
        outboxDispatcher.dispatchPendingEvents();

        assertThat(failureCounter.count()).isEqualTo(beforeFailures + 1.0);

        // Scrape Prometheus endpoint as ADMIN
        MvcResult prometheusResult = mockMvc.perform(get("/actuator/prometheus")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andReturn();

        String scrape = prometheusResult.getResponse().getContentAsString();
        assertThat(scrape).contains("runweave_outbox_events");
        assertThat(scrape).contains("runweave_outbox_oldest_pending_age_seconds");
        assertThat(scrape).contains("runweave_outbox_dispatch_failures_total");
        assertThat(scrape).contains("runweave_dlq_unresolved");
        assertThat(scrape).contains("runweave_worker_capacity_available");
        assertThat(scrape).contains("runweave_worker_active_jobs");

        // Ensure no sensitive identifiers or credentials appear in Prometheus output
        assertThat(scrape).doesNotContain(activeWorkerId);
        assertThat(scrape).doesNotContain(drainingWorkerId);
        assertThat(scrape).doesNotContain(dlqJob1.getId().toString());
        assertThat(scrape).doesNotContain(adminUser.getEmail());
        assertThat(scrape).doesNotContain(regularUser.getEmail());
        assertThat(scrape).doesNotContain("runweave_dev_password");
    }

    private User saveUser(String email, Role role) {
        User user = new User();
        user.setEmail(email);
        user.setFullName(role.name() + " User");
        user.setPasswordHash("hashed-password");
        user.setRole(role);
        return userRepository.save(user);
    }

    private Job saveJob(String name) {
        Job job = new Job();
        job.setName(name);
        job.setJobType(JobType.HTTP_WEBHOOK);
        job.setPriority(JobPriority.NORMAL);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setStatus(JobStatus.DEAD_LETTER);
        job.setMaxRetries(3);
        job.setRetryCount(3);
        job.setTimeoutMs(30000);
        job.setPayload(Map.of("url", "https://example.com/hook"));
        job.setCreatedBy(regularUser.getId());
        return jobRepository.save(job);
    }

    private void saveDlqEntry(Job job, Instant reprocessedAt) {
        DeadLetterJob entry = new DeadLetterJob();
        entry.setJobId(job.getId());
        entry.setJobSnapshot(Map.of("jobId", job.getId().toString()));
        entry.setFailureReason("failed");
        entry.setTotalAttempts(4);
        entry.setFailedAt(Instant.now());
        entry.setReprocessedAt(reprocessedAt);
        if (reprocessedAt != null) {
            entry.setReprocessedBy(adminUser.getId());
        }
        dlqRepository.save(entry);
    }

    private void saveWorker(String id, WorkerStatus status, int maxConcurrency, int activeJobs) {
        Worker worker = new Worker();
        worker.setId(id);
        worker.setHostname("host-" + status.name().toLowerCase());
        worker.setStatus(status);
        worker.setMaxConcurrency(maxConcurrency);
        worker.setActiveJobs(activeJobs);
        worker.setVersion("1.0.0");
        worker.setRegisteredAt(Instant.now());
        worker.setLastHeartbeatAt(Instant.now());
        workerRepository.save(worker);
    }

    private OutboxEvent saveOutboxEvent(OutboxStatus status, String eventType, Instant createdAt, Map<String, Object> payload) {
        OutboxEvent event = new OutboxEvent();
        event.setAggregateType("JOB");
        event.setAggregateId(UUID.randomUUID());
        event.setEventType(eventType);
        event.setPayload(payload);
        event.setStatus(status);
        event.setNextAttemptAt(createdAt);
        if (status == OutboxStatus.PUBLISHED) {
            event.setPublishedAt(createdAt.plusSeconds(1));
        }
        OutboxEvent saved = outboxEventRepository.save(event);
        jdbcTemplate.update(
                "UPDATE outbox_events SET created_at = ? WHERE id = ?",
                Timestamp.from(createdAt),
                saved.getId()
        );
        return outboxEventRepository.findById(saved.getId()).orElseThrow();
    }
}
