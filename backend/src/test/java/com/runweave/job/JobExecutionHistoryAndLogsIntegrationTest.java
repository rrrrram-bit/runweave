package com.runweave.job;

import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.LogLevel;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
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
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class JobExecutionHistoryAndLogsIntegrationTest {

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
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private JobLogRepository logRepository;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User owner;
    private User otherUser;
    private User adminUser;
    private String ownerToken;
    private String otherToken;
    private String adminToken;
    private String workerId;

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

        owner = saveUser("owner-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        otherUser = saveUser("other-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminUser = saveUser("admin-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);

        ownerToken = "Bearer " + jwtService.generateAccessToken(owner);
        otherToken = "Bearer " + jwtService.generateAccessToken(otherUser);
        adminToken = "Bearer " + jwtService.generateAccessToken(adminUser);

        workerId = "worker-api-test-" + UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO workers (id, hostname, status, max_concurrency) VALUES (?, 'localhost', 'ACTIVE', 10)",
                workerId
        );
    }

    @Test
    void paginatedExecutionHistoryOrdersByAttemptDescAndHidesFencingFields() throws Exception {
        Job job = createJob(owner.getId());
        for (int attempt = 1; attempt <= 5; attempt++) {
            createExecution(job.getId(), attempt);
        }

        // Page 0 (size 2) -> attempts [5, 4]
        MvcResult page0Result = mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", job.getId())
                        .param("page", "0")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executions", hasSize(2)))
                .andExpect(jsonPath("$.executions[*].attemptNumber", contains(5, 4)))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(2))
                .andExpect(jsonPath("$.totalElements").value(5))
                .andExpect(jsonPath("$.totalPages").value(3))
                .andExpect(jsonPath("$.hasNext").value(true))
                .andReturn();

        String body = page0Result.getResponse().getContentAsString();
        assertThat(body).doesNotContain("leaseToken");
        assertThat(body).doesNotContain("leaseEpoch");

        // Page 1 (size 2) -> attempts [3, 2]
        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", job.getId())
                        .param("page", "1")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executions[*].attemptNumber", contains(3, 2)))
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.hasNext").value(true));

        // Page 2 (size 2) -> attempt [1], hasNext = false
        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", job.getId())
                        .param("page", "2")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executions[*].attemptNumber", contains(1)))
                .andExpect(jsonPath("$.page").value(2))
                .andExpect(jsonPath("$.hasNext").value(false));
    }

    @Test
    void executionHistoryHandlesEmptyResultsValidationAndAuthorization() throws Exception {
        Job emptyJob = createJob(owner.getId());

        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", emptyJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executions", hasSize(0)))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.totalElements").value(0))
                .andExpect(jsonPath("$.totalPages").value(0))
                .andExpect(jsonPath("$.hasNext").value(false));

        // Invalid page / size -> 400 ProblemDetail
        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", emptyJob.getId())
                        .param("page", "-1")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", emptyJob.getId())
                        .param("size", "0")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", emptyJob.getId())
                        .param("size", "101")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        // Ownership & ADMIN & 404
        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", emptyJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, otherToken))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", emptyJob.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", UUID.randomUUID())
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isNotFound());
    }

    @Test
    void executionLogsSupportCursorPaginationValidationAndAuthorization() throws Exception {
        Job job = createJob(owner.getId());
        JobExecution exec = createExecution(job.getId(), 1);
        JobLog log1 = createLog(exec.getId(), "msg-1");
        JobLog log2 = createLog(exec.getId(), "msg-2");
        JobLog log3 = createLog(exec.getId(), "msg-3");

        // First cursor page (afterId=0, limit=2) -> [log1, log2], nextCursor=log2.id
        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("afterId", "0")
                        .param("limit", "2")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.logs", hasSize(2)))
                .andExpect(jsonPath("$.logs[0].id").value(log1.getId()))
                .andExpect(jsonPath("$.logs[1].id").value(log2.getId()))
                .andExpect(jsonPath("$.nextCursor").value(log2.getId()));

        // Second cursor page (afterId=log2.id, limit=2) -> [log3], nextCursor=log3.id
        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("afterId", String.valueOf(log2.getId()))
                        .param("limit", "2")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.logs", hasSize(1)))
                .andExpect(jsonPath("$.logs[0].id").value(log3.getId()))
                .andExpect(jsonPath("$.nextCursor").value(log3.getId()));

        // Empty tail -> nextCursor remains afterId
        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("afterId", String.valueOf(log3.getId()))
                        .param("limit", "1")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.logs", hasSize(0)))
                .andExpect(jsonPath("$.nextCursor").value(log3.getId()));

        // Boundary limit=500 succeeds
        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("afterId", "0")
                        .param("limit", "500")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.logs", hasSize(3)));

        // Invalid afterId / limit -> 400 ProblemDetail
        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("afterId", "-1")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("limit", "0")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .param("limit", "501")
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        // Ownership & ADMIN & 404
        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .header(HttpHeaders.AUTHORIZATION, otherToken))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", exec.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.logs", hasSize(3)));

        mockMvc.perform(get("/api/v1/executions/{executionId}/logs", UUID.randomUUID())
                        .header(HttpHeaders.AUTHORIZATION, ownerToken))
                .andExpect(status().isNotFound());
    }

    private User saveUser(String email, Role role) {
        User u = new User();
        u.setEmail(email);
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Tester");
        u.setRole(role);
        return userRepository.save(u);
    }

    private Job createJob(UUID userId) {
        Job job = new Job();
        job.setCreatedBy(userId);
        job.setName("API Test Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.COMPLETED);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(3);
        job.setRetryCount(0);
        job.setInitialBackoffMs(1000L);
        job.setBackoffMultiplier(2.0);
        job.setTimeoutMs(10_000L);
        job.setPayload(Map.of("source", "a", "destination", "b"));
        return jobRepository.save(job);
    }

    private JobExecution createExecution(UUID jobId, int attemptNumber) {
        JobExecution exec = new JobExecution();
        exec.setId(UUID.randomUUID());
        exec.setJobId(jobId);
        exec.setWorkerId(workerId);
        exec.setLeaseEpoch(attemptNumber);
        exec.setLeaseToken(UUID.randomUUID());
        exec.setAttemptNumber(attemptNumber);
        exec.setStatus(ExecutionStatus.SUCCEEDED);
        exec.setStartedAt(Instant.now().minusSeconds(10));
        exec.setFinishedAt(Instant.now());
        exec.setDurationMs(10_000L);
        return executionRepository.save(exec);
    }

    private JobLog createLog(UUID executionId, String message) {
        JobLog log = new JobLog();
        log.setExecutionId(executionId);
        log.setLevel(LogLevel.INFO);
        log.setMessage(message);
        log.setMetadata(Map.of("step", message));
        log.setLoggedAt(Instant.now());
        return logRepository.save(log);
    }
}
