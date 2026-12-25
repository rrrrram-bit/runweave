package com.runweave.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.artifact.Artifact;
import com.runweave.artifact.ArtifactRepository;
import com.runweave.artifact.ArtifactService;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ArtifactStatus;
import com.runweave.common.domain.Role;
import com.runweave.scheduler.RetentionCleanupService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.demo.enabled=true",
        "runweave.demo.account-email=public-demo@runweave.local",
        "runweave.demo.account-password=DemoPasswordForIntegrationTests123",
        "runweave.demo.job-create-max-requests=3",
        "runweave.demo.job-create-window-seconds=60",
        "runweave.demo.schedule-create-max-requests=2",
        "runweave.demo.schedule-create-window-seconds=60",
        "runweave.demo.max-active-schedules=2",
        "runweave.demo.data-retention=PT1H",
        "runweave.demo.artifact-ready-retention=PT1H",
        "runweave.scheduler.initial-delay-ms=600000",
        "runweave.worker.poll-initial-delay-ms=600000",
        "runweave.worker.heartbeat-initial-delay-ms=600000"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class DemoAccountIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private static Path tempArtifactsDir;

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) throws Exception {
        tempArtifactsDir = Files.createTempDirectory("runweave-demo-artifacts");
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("runweave.artifacts.storage-dir", () -> tempArtifactsDir.toAbsolutePath().toString());
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private UserRepository userRepository;
    @Autowired private JwtService jwtService;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private ArtifactService artifactService;
    @Autowired private ArtifactRepository artifactRepository;
    @Autowired private RetentionCleanupService retentionCleanupService;

    @Test
    void seededDemoAccountEnforcesWebhookBanAdminBanCapsRateLimitsAndCleanup() throws Exception {
        Set<String> keys = redisTemplate.keys("runweave:ratelimit:*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }

        // 1. Seeded demo account logs in cleanly with DEMO role
        User seededDemo = userRepository.findByEmailIgnoreCase("public-demo@runweave.local").orElseThrow();
        assertThat(seededDemo.getRole()).isEqualTo(Role.DEMO);

        String loginResponse = mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "email", "public-demo@runweave.local",
                                "password", "DemoPasswordForIntegrationTests123"
                        ))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.user.role").value("DEMO"))
                .andReturn()
                .getResponse()
                .getContentAsString();
        String demoToken = objectMapper.readTree(loginResponse).get("accessToken").asText();

        // Standard self-registration always assigns USER (never DEMO or ADMIN)
        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "email", "normal-user@runweave.local",
                                "password", "NormalUserPass123",
                                "fullName", "Normal User"
                        ))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.role").value("USER"));
        User normalUser = userRepository.findByEmailIgnoreCase("normal-user@runweave.local").orElseThrow();
        String normalToken = jwtService.generateAccessToken(normalUser);

        // 2. Demo user is prohibited from ADMIN and actuator operational endpoints
        mockMvc.perform(get("/api/v1/workers").header("Authorization", "Bearer " + demoToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/dlq").header("Authorization", "Bearer " + demoToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/admin/outbox").header("Authorization", "Bearer " + demoToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/admin/dashboard/summary").header("Authorization", "Bearer " + demoToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/actuator/metrics").header("Authorization", "Bearer " + demoToken))
                .andExpect(status().isForbidden());

        // 3. Cross-tenant isolation: DEMO cannot read another user's job
        String otherJobJson = mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + normalToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "normal-user-job",
                                "jobType", "DATA_SYNC",
                                "payload", Map.of("source", "a", "destination", "b", "recordCount", 5000)
                        ))))
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();
        String otherJobId = objectMapper.readTree(otherJobJson).get("id").asText();
        mockMvc.perform(get("/api/v1/jobs/" + otherJobId).header("Authorization", "Bearer " + demoToken))
                .andExpect(status().isForbidden());

        // 4. Demo user is prohibited from creating HTTP_WEBHOOK jobs or schedules
        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-webhook-blocked",
                                "jobType", "HTTP_WEBHOOK",
                                "payload", Map.of("url", "https://example.com/hook")
                        ))))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/schedules")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-webhook-sched-blocked",
                                "jobType", "HTTP_WEBHOOK",
                                "cronExpression", "0 * * * * *",
                                "payload", Map.of("url", "https://example.com/hook")
                        ))))
                .andExpect(status().isForbidden());

        // 5. Demo size/delay/timeout/retry caps reject oversized payloads cleanly (note failed attempts don't consume? actually JobController rate-limits before service call, so reset keys cleanly for rate limit step)
        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-too-many-records",
                                "jobType", "DATA_SYNC",
                                "payload", Map.of("source", "s", "destination", "d", "recordCount", 1001)
                        ))))
                .andExpect(status().isBadRequest());
        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-delay-too-far",
                                "jobType", "DATA_SYNC",
                                "scheduleType", "DELAYED",
                                "scheduledAt", Instant.now().plusSeconds(7200).toString(),
                                "payload", Map.of("source", "s", "destination", "d")
                        ))))
                .andExpect(status().isBadRequest());

        // Reset demo rate-limit bucket cleanly so we test exact 3/60s job and 2/60s schedule limits
        Set<String> postCapKeys = redisTemplate.keys("runweave:ratelimit:*");
        if (postCapKeys != null && !postCapKeys.isEmpty()) {
            redisTemplate.delete(postCapKeys);
        }

        // 6. Demo valid bounded jobs succeed with capped defaults (60000ms timeout, 2 retries) and 4th hits 429
        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-sync-ok",
                                "jobType", "DATA_SYNC",
                                "payload", Map.of("source", "s", "destination", "d", "recordCount", 250, "simulateStepDelayMs", 50)
                        ))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.timeoutMs").value(60000))
                .andExpect(jsonPath("$.maxRetries").value(2));

        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-report-ok",
                                "jobType", "REPORT_GENERATION",
                                "payload", Map.of("reportType", "summary", "format", "JSON", "sections", 2)
                        ))))
                .andExpect(status().isCreated());

        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-delayed-ok",
                                "jobType", "DATA_SYNC",
                                "scheduleType", "DELAYED",
                                "scheduledAt", Instant.now().plusSeconds(300).toString(),
                                "payload", Map.of("source", "s", "destination", "d")
                        ))))
                .andExpect(status().isCreated());

        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-rate-limited",
                                "jobType", "DATA_SYNC",
                                "payload", Map.of("source", "s", "destination", "d")
                        ))))
                .andExpect(status().isTooManyRequests());

        // Demo schedule rate limit (2/60s): 2 valid schedules succeed, 3rd returns 429
        for (int i = 1; i <= 2; i++) {
            mockMvc.perform(post("/api/v1/schedules")
                            .header("Authorization", "Bearer " + demoToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(Map.of(
                                    "name", "demo-sched-" + i,
                                    "jobType", "DATA_SYNC",
                                    "cronExpression", "0 * * * * *",
                                    "payload", Map.of("source", "s", "destination", "d")
                            ))))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.timeoutMs").value(60000));
        }
        mockMvc.perform(post("/api/v1/schedules")
                        .header("Authorization", "Bearer " + demoToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "demo-sched-rate-limited",
                                "jobType", "DATA_SYNC",
                                "cronExpression", "0 * * * * *",
                                "payload", Map.of("source", "s", "destination", "d")
                        ))))
                .andExpect(status().isTooManyRequests());

        // 7. Automatic demo cleanup deletes expired terminal demo artifact + job/execution/log/DLQ/schedule
        //    while preserving active demo jobs and older normal USER jobs.
        String workerId = "demo-cleanup-worker";
        jdbcTemplate.update(
                "INSERT INTO workers (id, hostname, status, max_concurrency, active_jobs) VALUES (?, 'demo-host', 'ACTIVE', 10, 0) "
                        + "ON CONFLICT (id) DO NOTHING",
                workerId
        );

        Instant oldTs = Instant.now().minus(Duration.ofHours(3));
        UUID expiredDemoJobId = UUID.randomUUID();
        UUID expiredDemoExecId = UUID.randomUUID();
        UUID expiredDemoScheduleId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO job_schedules (id, created_by, name, job_type, payload, priority, cron_expression, timezone, misfire_policy, "
                        + "max_retries, initial_backoff_ms, backoff_multiplier, timeout_ms, is_active, next_run_at, created_at, updated_at) "
                        + "VALUES (?, ?, 'expired-demo-sched', 'DATA_SYNC', '{}'::jsonb, 'NORMAL', '0 * * * * *', 'UTC', 'FIRE_ONCE', "
                        + "2, 5000, 2.0, 60000, true, ?, ?, ?)",
                expiredDemoScheduleId, seededDemo.getId(), Timestamp.from(oldTs), Timestamp.from(oldTs), Timestamp.from(oldTs)
        );
        jdbcTemplate.update(
                "INSERT INTO jobs (id, created_by, schedule_id, name, job_type, payload, priority, status, schedule_type, "
                        + "max_retries, retry_count, initial_backoff_ms, backoff_multiplier, timeout_ms, created_at, updated_at) "
                        + "VALUES (?, ?, ?, 'expired-demo-report', 'REPORT_GENERATION', '{}'::jsonb, 'NORMAL', 'COMPLETED', 'IMMEDIATE', "
                        + "2, 0, 5000, 2.0, 60000, ?, ?)",
                expiredDemoJobId, seededDemo.getId(), expiredDemoScheduleId, Timestamp.from(oldTs), Timestamp.from(oldTs)
        );
        jdbcTemplate.update(
                "INSERT INTO job_executions (id, job_id, worker_id, lease_epoch, attempt_number, status, started_at, finished_at, created_at) "
                        + "VALUES (?, ?, ?, 1, 1, 'SUCCEEDED', ?, ?, ?)",
                expiredDemoExecId, expiredDemoJobId, workerId, Timestamp.from(oldTs), Timestamp.from(oldTs), Timestamp.from(oldTs)
        );
        jdbcTemplate.update(
                "INSERT INTO job_logs (execution_id, level, message, logged_at) VALUES (?, 'INFO', 'demo-log', ?)",
                expiredDemoExecId, Timestamp.from(oldTs)
        );
        jdbcTemplate.update(
                "INSERT INTO dead_letter_jobs (id, job_id, last_execution_id, job_snapshot, failure_reason, total_attempts, failed_at) "
                        + "VALUES (?, ?, ?, '{}'::jsonb, 'none', 1, ?)",
                UUID.randomUUID(), expiredDemoJobId, expiredDemoExecId, Timestamp.from(oldTs)
        );

        Artifact staged = artifactService.stageArtifact(
                expiredDemoJobId,
                expiredDemoExecId,
                "demo-report.json",
                "application/json",
                "JSON",
                "{\"ok\":true}".getBytes(StandardCharsets.UTF_8)
        );
        int promoted = jdbcTemplate.update(
                "UPDATE artifacts SET status = 'READY' WHERE id = ? AND execution_id = ? AND job_id = ? AND status = 'STAGED'",
                staged.getId(), expiredDemoExecId, expiredDemoJobId
        );
        assertThat(promoted).isEqualTo(1);
        jdbcTemplate.update("UPDATE artifacts SET created_at = ? WHERE id = ?", Timestamp.from(oldTs), staged.getId());
        Path artifactFile = tempArtifactsDir.resolve(staged.getStorageKey());
        assertThat(Files.exists(artifactFile)).isTrue();

        // Also backdate normal USER job by 3h — must NOT be deleted by demo retention cleanup
        jdbcTemplate.update("UPDATE jobs SET status = 'COMPLETED', updated_at = ? WHERE id = ?",
                Timestamp.from(oldTs), UUID.fromString(otherJobId));

        int deletedArtifacts = artifactService.cleanupExpiredDemoReadyArtifacts();
        assertThat(deletedArtifacts).isEqualTo(1);
        assertThat(Files.exists(artifactFile)).isFalse();
        assertThat(artifactRepository.findById(staged.getId())).isEmpty();

        RetentionCleanupService.RetentionCleanupSummary cleanupSummary = retentionCleanupService.runCleanup(Instant.now());
        assertThat(cleanupSummary.failedCategories()).isZero();
        assertThat(cleanupSummary.deletedDemoRecords()).isGreaterThanOrEqualTo(2); // job + expired schedule

        Integer expiredJobCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM jobs WHERE id = ?", Integer.class, expiredDemoJobId);
        Integer expiredExecCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM job_executions WHERE job_id = ?", Integer.class, expiredDemoJobId);
        Integer expiredScheduleCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM job_schedules WHERE id = ?", Integer.class, expiredDemoScheduleId);
        Integer normalUserJobCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM jobs WHERE id = ?", Integer.class, UUID.fromString(otherJobId));
        Integer activeDemoJobCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM jobs WHERE created_by = ?", Integer.class, seededDemo.getId());

        assertThat(expiredJobCount).isZero();
        assertThat(expiredExecCount).isZero();
        assertThat(expiredScheduleCount).isZero();
        assertThat(normalUserJobCount).isEqualTo(1);
        assertThat(activeDemoJobCount).isEqualTo(3); // 3 recent demo jobs remain intact
    }
}
