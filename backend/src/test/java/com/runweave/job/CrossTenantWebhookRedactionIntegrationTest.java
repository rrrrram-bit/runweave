package com.runweave.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class CrossTenantWebhookRedactionIntegrationTest {

    private static final String URL_TOKEN_SECRET = "url-secret-tok-901";
    private static final String URL_API_KEY_SECRET = "url-secret-key-902";
    private static final String URL_SIG_SECRET = "url-secret-sig-903";
    private static final String HEADER_BEARER_SECRET = "bearer-secret-904";
    private static final String HEADER_BASIC_SECRET = "dXNlcjpwYXNzOTk5"; // user:pass999
    private static final String HEADER_API_KEY_SECRET = "hdr-api-key-905";
    private static final String HEADER_AUTH_SECRET = "hdr-xauth-906";
    private static final String HEADER_SIG_SECRET = "hdr-hmac-sig-907";
    private static final String BODY_CLIENT_SECRET = "nested-client-sec-908";
    private static final String BODY_ARRAY_PASSWORD = "array-password-909";
    private static final String BODY_ARRAY_BEARER = "array-bearer-jwt-910";
    private static final String ADMIN_OWN_SECRET = "admin-own-bearer-911";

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
        registry.add("runweave.rate-limit.job-create.requests", () -> 500);
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private UserRepository userRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobScheduleRepository scheduleRepository;
    @Autowired private JwtService jwtService;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private StringRedisTemplate redisTemplate;

    private User tenantA;
    private User tenantB;
    private User adminUser;
    private String tenantAAuth;
    private String tenantBAuth;
    private String adminAuth;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM job_schedules");
        jdbcTemplate.execute("DELETE FROM refresh_tokens");
        jdbcTemplate.execute("DELETE FROM users");
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();

        tenantA = saveUser("tenant-a-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        tenantB = saveUser("tenant-b-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminUser = saveUser("admin-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);

        tenantAAuth = "Bearer " + jwtService.generateAccessToken(tenantA);
        tenantBAuth = "Bearer " + jwtService.generateAccessToken(tenantB);
        adminAuth = "Bearer " + jwtService.generateAccessToken(adminUser);
    }

    @Test
    void crossTenantAdminReadsRedactWebhookSecretsWithoutMutatingStoredJobPayloadsWhilePreservingOwnerAccess()
            throws Exception {
        Map<String, Object> webhookPayload = buildRichWebhookPayload();
        String createBody = objectMapper.writeValueAsString(Map.of(
                "name", "tenant-a-webhook-job",
                "jobType", "HTTP_WEBHOOK",
                "payload", webhookPayload
        ));

        // 1. Owner creates and receives full unredacted payload
        MvcResult createdRes = mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, tenantAAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("Bearer " + HEADER_BEARER_SECRET))
                .andExpect(jsonPath("$.payload.body.nested.clientSecret").value(BODY_CLIENT_SECRET))
                .andReturn();

        UUID tenantJobId = UUID.fromString(
                objectMapper.readTree(createdRes.getResponse().getContentAsString()).get("id").asText());

        // Owner retains full access on GET /jobs/{id} and GET /jobs
        MvcResult ownerGet = mockMvc.perform(get("/api/v1/jobs/{jobId}", tenantJobId)
                        .header(HttpHeaders.AUTHORIZATION, tenantAAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("Bearer " + HEADER_BEARER_SECRET))
                .andExpect(jsonPath("$.payload.headers['X-Webhook-Signature']").value(HEADER_SIG_SECRET))
                .andExpect(jsonPath("$.payload.body.items[0].password").value(BODY_ARRAY_PASSWORD))
                .andReturn();
        assertThat(ownerGet.getResponse().getContentAsString()).contains(URL_TOKEN_SECRET);

        mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, tenantAAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].payload.headers.Authorization").value("Bearer " + HEADER_BEARER_SECRET));

        // 2. Other tenant (USER) is denied access to single resource and sees nothing in list
        mockMvc.perform(get("/api/v1/jobs/{jobId}", tenantJobId)
                        .header(HttpHeaders.AUTHORIZATION, tenantBAuth))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, tenantBAuth)
                        .param("userId", tenantA.getId().toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(0));

        // 3. Cross-tenant ADMIN reads (GET by ID, GET list, POST cancel) redact all secrets while keeping debug fields
        MvcResult adminGet = mockMvc.perform(get("/api/v1/jobs/{jobId}", tenantJobId)
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload.method").value("POST"))
                .andExpect(jsonPath("$.payload.headers['Content-Type']").value("application/json"))
                .andExpect(jsonPath("$.payload.headers['X-Request-Id']").value("req-42"))
                .andExpect(jsonPath("$.payload.headers.Authorization").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.headers['X-My-Api-Key']").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.headers['X-Auth']").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.headers['X-Webhook-Signature']").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.headers['X-Custom-Basic']").value("Basic [REDACTED]"))
                .andExpect(jsonPath("$.payload.body.event").value("order.created"))
                .andExpect(jsonPath("$.payload.body.author").value("ops-bot"))
                .andExpect(jsonPath("$.payload.body.nested.clientSecret").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.body.items[0].password").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.body.items[1]").value("Bearer [REDACTED]"))
                .andExpect(jsonPath("$.payload.body.items[2].kind").value("audit"))
                .andReturn();
        assertContainsNoSecrets(adminGet.getResponse().getContentAsString());
        assertThat(adminGet.getResponse().getContentAsString())
                .contains("https://93.184.216.34/hooks/orders?mode=live&token=[REDACTED]&api-key=[REDACTED]&sig=[REDACTED]&webhook_secret=[REDACTED]&access_key=[REDACTED]");
        assertThat(adminGet.getResponse().getContentAsString())
                .contains("\"publicKey\":\"pk_safe_1\"")
                .contains("\"tokenCount\":3")
                .contains("\"author\":\"ops-bot\"");

        MvcResult adminList = mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, adminAuth)
                        .param("userId", tenantA.getId().toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].payload.headers.Authorization").value("[REDACTED]"))
                .andExpect(jsonPath("$.content[0].payload.body.event").value("order.created"))
                .andReturn();
        assertContainsNoSecrets(adminList.getResponse().getContentAsString());

        MvcResult adminCancel = mockMvc.perform(post("/api/v1/jobs/{jobId}/cancel", tenantJobId)
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.payload.headers.Authorization").value("[REDACTED]"))
                .andReturn();
        assertContainsNoSecrets(adminCancel.getResponse().getContentAsString());

        // 4. Stored PostgreSQL job payload remains untouched
        Job stored = jobRepository.findById(tenantJobId).orElseThrow();
        assertThat(stored.getPayload().get("url").toString()).contains(URL_TOKEN_SECRET, URL_API_KEY_SECRET, URL_SIG_SECRET);
        @SuppressWarnings("unchecked")
        Map<String, Object> storedHeaders = (Map<String, Object>) stored.getPayload().get("headers");
        assertThat(storedHeaders.get("Authorization")).isEqualTo("Bearer " + HEADER_BEARER_SECRET);
        assertThat(storedHeaders.get("X-Webhook-Signature")).isEqualTo(HEADER_SIG_SECRET);

        // 5. ADMIN's own job retains full unredacted owner access
        String adminJobBody = objectMapper.writeValueAsString(Map.of(
                "name", "admin-own-webhook",
                "jobType", "HTTP_WEBHOOK",
                "payload", Map.of(
                        "url", "https://93.184.216.34/admin-own",
                        "headers", Map.of("Authorization", "Bearer " + ADMIN_OWN_SECRET)
                )
        ));
        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, adminAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(adminJobBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("Bearer " + ADMIN_OWN_SECRET));
    }

    @Test
    void crossTenantAdminReadsRedactWebhookScheduleSecretsWithoutMutatingStoredSchedulesWhilePreservingOwnerAccess()
            throws Exception {
        Map<String, Object> webhookPayload = buildRichWebhookPayload();
        String createBody = objectMapper.writeValueAsString(Map.of(
                "name", "tenant-a-webhook-schedule",
                "jobType", "HTTP_WEBHOOK",
                "cronExpression", "0 */5 * * * *",
                "timezone", "UTC",
                "payload", webhookPayload
        ));

        // 1. Owner creates and retains full unredacted schedule payload
        MvcResult createdRes = mockMvc.perform(post("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, tenantAAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("Bearer " + HEADER_BEARER_SECRET))
                .andReturn();

        UUID scheduleId = UUID.fromString(
                objectMapper.readTree(createdRes.getResponse().getContentAsString()).get("id").asText());

        MvcResult ownerGet = mockMvc.perform(get("/api/v1/schedules/{scheduleId}", scheduleId)
                        .header(HttpHeaders.AUTHORIZATION, tenantAAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("Bearer " + HEADER_BEARER_SECRET))
                .andExpect(jsonPath("$.payload.body.nested.clientSecret").value(BODY_CLIENT_SECRET))
                .andReturn();
        assertThat(ownerGet.getResponse().getContentAsString()).contains(URL_TOKEN_SECRET);

        // 2. Other tenant (USER) is denied access and sees nothing in schedule list
        mockMvc.perform(get("/api/v1/schedules/{scheduleId}", scheduleId)
                        .header(HttpHeaders.AUTHORIZATION, tenantBAuth))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, tenantBAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(0));

        // 3. Cross-tenant ADMIN reads (GET by ID, GET list, POST pause, POST resume) redact all secrets
        MvcResult adminGet = mockMvc.perform(get("/api/v1/schedules/{scheduleId}", scheduleId)
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload.method").value("POST"))
                .andExpect(jsonPath("$.payload.headers['Content-Type']").value("application/json"))
                .andExpect(jsonPath("$.payload.headers.Authorization").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.headers['X-Auth']").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.headers['X-Webhook-Signature']").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.body.event").value("order.created"))
                .andExpect(jsonPath("$.payload.body.nested.clientSecret").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.body.items[0].password").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.body.items[1]").value("Bearer [REDACTED]"))
                .andReturn();
        assertContainsNoSecrets(adminGet.getResponse().getContentAsString());

        MvcResult adminList = mockMvc.perform(get("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].payload.headers.Authorization").value("[REDACTED]"))
                .andReturn();
        assertContainsNoSecrets(adminList.getResponse().getContentAsString());

        MvcResult adminPause = mockMvc.perform(post("/api/v1/schedules/{scheduleId}/pause", scheduleId)
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("[REDACTED]"))
                .andReturn();
        assertContainsNoSecrets(adminPause.getResponse().getContentAsString());

        MvcResult adminResume = mockMvc.perform(post("/api/v1/schedules/{scheduleId}/resume", scheduleId)
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("[REDACTED]"))
                .andReturn();
        assertContainsNoSecrets(adminResume.getResponse().getContentAsString());

        // 4. Stored PostgreSQL schedule payload remains untouched
        JobSchedule stored = scheduleRepository.findById(scheduleId).orElseThrow();
        assertThat(stored.getPayload().get("url").toString()).contains(URL_TOKEN_SECRET, URL_API_KEY_SECRET, URL_SIG_SECRET);
        @SuppressWarnings("unchecked")
        Map<String, Object> storedHeaders = (Map<String, Object>) stored.getPayload().get("headers");
        assertThat(storedHeaders.get("Authorization")).isEqualTo("Bearer " + HEADER_BEARER_SECRET);
        assertThat(storedHeaders.get("X-My-Api-Key")).isEqualTo(HEADER_API_KEY_SECRET);

        // 5. ADMIN's own schedule retains full unredacted owner access
        String adminScheduleBody = objectMapper.writeValueAsString(Map.of(
                "name", "admin-own-webhook-sched",
                "jobType", "HTTP_WEBHOOK",
                "cronExpression", "0 */10 * * * *",
                "timezone", "UTC",
                "payload", Map.of(
                        "url", "https://93.184.216.34/admin-own-sched",
                        "headers", Map.of("Authorization", "Bearer " + ADMIN_OWN_SECRET)
                )
        ));
        mockMvc.perform(post("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, adminAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(adminScheduleBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.payload.headers.Authorization").value("Bearer " + ADMIN_OWN_SECRET));
    }

    @Test
    void crossTenantAdminReadsRedactExecutionResultSummariesWithoutMutatingStoredRowsWhilePreservingOwnerAccess()
            throws Exception {
        Worker worker = new Worker();
        worker.setId("redaction-exec-worker");
        worker.setHostname("localhost");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(5);
        worker.setActiveJobs(0);
        workerRepository.save(worker);

        Job job = new Job();
        job.setCreatedBy(tenantA.getId());
        job.setName("tenant-a-sync");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.COMPLETED);
        job.setPayload(Map.of("source", "crm", "destination", "dw"));
        job = jobRepository.save(job);

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("mode", "SIMULATED");
        summary.put("source", "postgresql://syncuser:sync-db-secret@db.internal:5432/prod");
        summary.put("destination", "https://dest.example.com/ingest?webhook_secret=dest-ws-secret&mode=batch");
        summary.put("botToken", "exec-bot-tok-999");
        summary.put("webhook_secret", "exec-ws-999");
        summary.put("recordsProcessed", 250);
        summary.put("tokenCount", 5);
        summary.put("publicKey", "pk_safe_exec");
        summary.put("nested", Map.of("signing_secret", "exec-sign-999", "author", "pipeline"));

        JobExecution execution = new JobExecution();
        execution.setId(UUID.randomUUID());
        execution.setJobId(job.getId());
        execution.setWorkerId(worker.getId());
        execution.setLeaseEpoch(1L);
        execution.setAttemptNumber(1);
        execution.setStatus(ExecutionStatus.SUCCEEDED);
        execution.setErrorMessage("Callback failed for https://hooks.example.com?bot_token=err-bot-secret&ok=1");
        execution.setResultSummary(summary);
        execution = executionRepository.save(execution);

        // 1. Owner retains full unredacted resultSummary and errorMessage
        MvcResult ownerRes = mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, tenantAAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executions[0].resultSummary.source")
                        .value("postgresql://syncuser:sync-db-secret@db.internal:5432/prod"))
                .andExpect(jsonPath("$.executions[0].resultSummary.botToken").value("exec-bot-tok-999"))
                .andExpect(jsonPath("$.executions[0].resultSummary.nested.signing_secret").value("exec-sign-999"))
                .andReturn();
        assertThat(ownerRes.getResponse().getContentAsString()).contains("err-bot-secret", "dest-ws-secret");

        // 2. Cross-tenant USER is forbidden
        mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, tenantBAuth))
                .andExpect(status().isForbidden());

        // 3. Cross-tenant ADMIN gets redacted resultSummary & errorMessage while harmless fields stay intact
        MvcResult adminRes = mockMvc.perform(get("/api/v1/jobs/{jobId}/executions", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminAuth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executions[0].resultSummary.mode").value("SIMULATED"))
                .andExpect(jsonPath("$.executions[0].resultSummary.source")
                        .value("postgresql://syncuser:[REDACTED]@db.internal:5432/prod"))
                .andExpect(jsonPath("$.executions[0].resultSummary.destination")
                        .value("https://dest.example.com/ingest?webhook_secret=[REDACTED]&mode=batch"))
                .andExpect(jsonPath("$.executions[0].resultSummary.botToken").value("[REDACTED]"))
                .andExpect(jsonPath("$.executions[0].resultSummary.webhook_secret").value("[REDACTED]"))
                .andExpect(jsonPath("$.executions[0].resultSummary.recordsProcessed").value(250))
                .andExpect(jsonPath("$.executions[0].resultSummary.tokenCount").value(5))
                .andExpect(jsonPath("$.executions[0].resultSummary.publicKey").value("pk_safe_exec"))
                .andExpect(jsonPath("$.executions[0].resultSummary.nested.signing_secret").value("[REDACTED]"))
                .andExpect(jsonPath("$.executions[0].resultSummary.nested.author").value("pipeline"))
                .andExpect(jsonPath("$.executions[0].errorMessage")
                        .value("Callback failed for https://hooks.example.com?bot_token=[REDACTED]&ok=1"))
                .andReturn();
        assertThat(adminRes.getResponse().getContentAsString())
                .doesNotContain("sync-db-secret", "dest-ws-secret", "exec-bot-tok-999", "exec-ws-999",
                        "exec-sign-999", "err-bot-secret");

        // 4. Stored PostgreSQL execution row remains unmutated
        JobExecution stored = executionRepository.findById(execution.getId()).orElseThrow();
        assertThat(stored.getResultSummary().get("botToken")).isEqualTo("exec-bot-tok-999");
        assertThat(stored.getResultSummary().get("source"))
                .isEqualTo("postgresql://syncuser:sync-db-secret@db.internal:5432/prod");
    }

    private static Map<String, Object> buildRichWebhookPayload() {
        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put("Content-Type", "application/json");
        headers.put("X-Request-Id", "req-42");
        headers.put("Authorization", "Bearer " + HEADER_BEARER_SECRET);
        headers.put("X-My-Api-Key", HEADER_API_KEY_SECRET);
        headers.put("X-Auth", HEADER_AUTH_SECRET);
        headers.put("X-Webhook-Signature", HEADER_SIG_SECRET);
        headers.put("X-Custom-Basic", "Basic " + HEADER_BASIC_SECRET);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("event", "order.created");
        body.put("author", "ops-bot");
        body.put("publicKey", "pk_safe_1");
        body.put("tokenCount", 3);
        body.put("rawFormBody", "webhook_secret=" + BODY_CLIENT_SECRET + "&mode=live");
        body.put("nested", Map.of("clientSecret", BODY_CLIENT_SECRET, "bot_token", BODY_ARRAY_PASSWORD, "region", "eu-west-1"));
        body.put("items", List.of(
                Map.of("password", BODY_ARRAY_PASSWORD),
                "Bearer " + BODY_ARRAY_BEARER,
                Map.of("kind", "audit")
        ));

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("url", "https://93.184.216.34/hooks/orders?mode=live&token="
                + URL_TOKEN_SECRET + "&api-key=" + URL_API_KEY_SECRET + "&sig=" + URL_SIG_SECRET
                + "&webhook_secret=" + URL_TOKEN_SECRET + "&access_key=" + URL_API_KEY_SECRET);
        payload.put("method", "POST");
        payload.put("headers", headers);
        payload.put("body", body);
        return payload;
    }

    private static void assertContainsNoSecrets(String responseBody) {
        for (String secret : List.of(
                URL_TOKEN_SECRET,
                URL_API_KEY_SECRET,
                URL_SIG_SECRET,
                HEADER_BEARER_SECRET,
                HEADER_BASIC_SECRET,
                HEADER_API_KEY_SECRET,
                HEADER_AUTH_SECRET,
                HEADER_SIG_SECRET,
                BODY_CLIENT_SECRET,
                BODY_ARRAY_PASSWORD,
                BODY_ARRAY_BEARER
        )) {
            assertThat(responseBody).doesNotContain(secret);
        }
    }

    private User saveUser(String email, Role role) {
        User user = new User();
        user.setEmail(email);
        user.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        user.setFullName(role.name() + " User");
        user.setRole(role);
        return userRepository.save(user);
    }
}
