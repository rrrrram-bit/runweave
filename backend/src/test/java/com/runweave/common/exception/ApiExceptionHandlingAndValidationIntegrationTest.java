package com.runweave.common.exception;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.JobScheduleRepository;
import com.runweave.worker.handler.JobPayloadSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class ApiExceptionHandlingAndValidationIntegrationTest {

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
        registry.add("runweave.rate-limit.auth.requests", () -> 500);
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private UserRepository userRepository;
    @Autowired private JwtService jwtService;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private StringRedisTemplate redisTemplate;

    @MockitoSpyBean
    private JobRepository jobRepository;

    @MockitoSpyBean
    private JobScheduleRepository scheduleRepository;

    private User regularUser;
    private String userAuth;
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

        regularUser = new User();
        regularUser.setEmail("api-user@runweave.io");
        regularUser.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        regularUser.setFullName("API User");
        regularUser.setRole(Role.USER);
        regularUser = userRepository.save(regularUser);

        User adminUser = new User();
        adminUser.setEmail("api-admin@runweave.io");
        adminUser.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        adminUser.setFullName("API Admin");
        adminUser.setRole(Role.ADMIN);
        adminUser = userRepository.save(adminUser);

        userAuth = "Bearer " + jwtService.generateAccessToken(regularUser);
        adminAuth = "Bearer " + jwtService.generateAccessToken(adminUser);
    }

    @Test
    void handlesMalformedJsonInvalidSortAndInvalidPaginationWithoutExposingInternals() throws Exception {
        // Malformed JSON -> 400
        String malformedResp = mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{invalid-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail").value("Malformed JSON request body or invalid field value"))
                .andReturn().getResponse().getContentAsString();
        assertThat(malformedResp).doesNotContain("Jackson").doesNotContain("Exception");

        // Invalid sort property -> 400 (jobs and schedules)
        mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("sort", "nonExistentField,desc"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail").value("Invalid sort property: nonExistentField"));

        mockMvc.perform(get("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("sort", "unknownCol,asc"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail").value("Invalid sort property: unknownCol"));

        // Invalid pagination params -> 400
        mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("page", "-1"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("size", "101"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("size", "0"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/workers")
                        .header(HttpHeaders.AUTHORIZATION, adminAuth)
                        .param("page", "-2"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void enforcesPayloadDepthAndByteSizeBoundsEquivalentlyAcrossJobsAndSchedules() throws Exception {
        // 1. Depth 32 accepted for both jobs and schedules
        Map<String, Object> valid32 = nestedMap(32);
        String validJobJson = objectMapper.writeValueAsString(Map.of(
                "name", "valid-depth-32-job",
                "jobType", "DATA_SYNC",
                "payload", valid32
        ));
        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validJobJson))
                .andExpect(status().isCreated());

        String validScheduleJson = objectMapper.writeValueAsString(Map.of(
                "name", "valid-depth-32-sched",
                "jobType", "DATA_SYNC",
                "cronExpression", "0 0 * * * *",
                "timezone", "UTC",
                "payload", valid32
        ));
        mockMvc.perform(post("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validScheduleJson))
                .andExpect(status().isCreated());

        // 2. Depth > 32 rejected with 400 and never persisted
        Map<String, Object> tooDeep = nestedMap(JobPayloadSupport.MAX_NESTING_DEPTH + 2);
        long jobsBefore = jobRepository.count();
        long schedulesBefore = scheduleRepository.count();

        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "deep-job", "jobType", "DATA_SYNC", "payload", tooDeep))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("nesting depth")));

        mockMvc.perform(post("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "deep-sched", "jobType", "DATA_SYNC",
                                "cronExpression", "0 0 * * * *", "payload", tooDeep))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("nesting depth")));

        // 3. Oversized payload rejected with 400 and never persisted
        Map<String, Object> oversized = Map.of("blob", "x".repeat(JobPayloadSupport.MAX_PAYLOAD_BYTES));
        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "big-job", "jobType", "DATA_SYNC", "payload", oversized))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("maximum allowed size")));

        mockMvc.perform(post("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "name", "big-sched", "jobType", "DATA_SYNC",
                                "cronExpression", "0 0 * * * *", "payload", oversized))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("maximum allowed size")));

        assertThat(jobRepository.count()).isEqualTo(jobsBefore);
        assertThat(scheduleRepository.count()).isEqualTo(schedulesBefore);
    }

    @Test
    void handlesConcurrentIdempotencyUniqueViolationsAndOptimisticLockingWithConflictOrReplay() throws Exception {
        // 1. Concurrent identical Idempotency-Key creates single job (one 201, one 200)
        String key = "race-idem-" + UUID.randomUUID();
        String body = """
                {"name":"idem-race-job","jobType":"DATA_SYNC","payload":{"source":"a","destination":"b"}}
                """;
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        List<Integer> statuses = Collections.synchronizedList(new ArrayList<>());
        List<String> ids = Collections.synchronizedList(new ArrayList<>());

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    MvcResult res = mockMvc.perform(post("/api/v1/jobs")
                                    .header(HttpHeaders.AUTHORIZATION, userAuth)
                                    .header("Idempotency-Key", key)
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content(body))
                            .andReturn();
                    statuses.add(res.getResponse().getStatus());
                    ids.add(objectMapper.readTree(res.getResponse().getContentAsString()).get("id").asText());
                    return null;
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(statuses).containsExactlyInAnyOrder(201, 200);
        assertThat(ids).hasSize(2);
        assertThat(ids.get(0)).isEqualTo(ids.get(1));

        // 2. Concurrent different payload with same Idempotency-Key -> 409 Conflict
        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .header("Idempotency-Key", key)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"idem-diff","jobType":"DATA_SYNC","payload":{"source":"other","destination":"b"}}
                                """))
                .andExpect(status().isConflict());

        // 3. DataIntegrityViolationException maps cleanly to 409 without SQL details
        String conflictEmail = "dup-race-" + UUID.randomUUID() + "@runweave.io";
        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"Password123!","fullName":"First"}
                                """.formatted(conflictEmail)))
                .andExpect(status().isCreated());
        String dupResp = mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"Password123!","fullName":"Second"}
                                """.formatted(conflictEmail)))
                .andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsString();
        assertThat(dupResp).doesNotContain("SQL").doesNotContain("uq_");

        // 4. Optimistic locking conflict maps cleanly to 409 Conflict (not 500)
        Job job = new Job();
        job.setCreatedBy(regularUser.getId());
        job.setName("opt-lock-job");
        job.setJobType(JobType.DATA_SYNC);
        job.setStatus(JobStatus.QUEUED);
        job.setPayload(Map.of("source", "a", "destination", "b"));
        job = jobRepository.save(job);

        doThrow(new ObjectOptimisticLockingFailureException(Job.class, job.getId()))
                .when(jobRepository).save(any(Job.class));
        mockMvc.perform(post("/api/v1/jobs/{jobId}/cancel", job.getId())
                        .header(HttpHeaders.AUTHORIZATION, userAuth))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("Resource was modified concurrently; please retry"));

        // Direct DataIntegrityViolationException without idempotency key also returns 409 cleanly
        doThrow(new DataIntegrityViolationException("duplicate key violates uq_secret_sql_constraint"))
                .when(jobRepository).saveAndFlush(any(Job.class));
        String conflictResp = mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"constraint-job","jobType":"DATA_SYNC","payload":{"source":"a","destination":"b"}}
                                """))
                .andExpect(status().isConflict())
                .andReturn().getResponse().getContentAsString();
        assertThat(conflictResp).doesNotContain("uq_secret_sql_constraint");
    }

    @Test
    void rejectsInvalidReportGenerationPayloadsWith400AndAcceptsStructuredMetricsTableAndTextOnJobsAndSchedules()
            throws Exception {
        List<String> invalidPayloads = List.of(
                """
                {"reportType":"daily","format":"XLSX","sections":2}
                """,
                """
                {"reportType":"daily","format":"PDF","sections":[{"name":"Missing Type","content":"Hello"}]}
                """,
                """
                {"reportType":"daily","format":"PDF","sections":[{"name":"Bad Table","type":"TABLE","columns":["A","B","C"],"rows":[["1","2"]]}]}
                """,
                """
                {"reportType":"daily","format":"PDF","sections":[{"name":"Bad Metrics","type":"METRICS","metrics":[{"label":"Latency","value":""}]}]}
                """,
                """
                {"reportType":"daily","format":"PDF","sections":["Plain Name",{"name":"Obj","type":"TEXT","content":"Body"}]}
                """
        );

        for (String payloadJson : invalidPayloads) {
            mockMvc.perform(post("/api/v1/jobs")
                            .header(HttpHeaders.AUTHORIZATION, userAuth)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"bad-report-job\",\"jobType\":\"REPORT_GENERATION\",\"payload\":" + payloadJson + "}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));

            mockMvc.perform(post("/api/v1/schedules")
                            .header(HttpHeaders.AUTHORIZATION, userAuth)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"bad-report-sched\",\"jobType\":\"REPORT_GENERATION\",\"cronExpression\":\"0 */5 * * * *\",\"timezone\":\"UTC\",\"payload\":" + payloadJson + "}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400));
        }

        String validStructuredPayload = """
                {
                  "reportType": "daily-reconciliation",
                  "format": "PDF",
                  "title": "Daily Ops Report",
                  "sections": [
                    {"name": "Summary", "type": "TEXT", "paragraphs": ["Line one", "Line two"]},
                    {"name": "KPIs", "type": "METRICS", "metrics": [{"label": "Volume", "value": "1.25M", "unit": "EUR", "status": "Verified"}]},
                    {"name": "Details", "type": "TABLE", "columns": ["Account", "Status"], "rows": [["EU-1", "OK"]]}
                  ]
                }
                """;

        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"valid-report-job\",\"jobType\":\"REPORT_GENERATION\",\"payload\":" + validStructuredPayload + "}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.jobType").value("REPORT_GENERATION"));

        mockMvc.perform(post("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"valid-report-sched\",\"jobType\":\"REPORT_GENERATION\",\"cronExpression\":\"0 */5 * * * *\",\"timezone\":\"UTC\",\"payload\":" + validStructuredPayload + "}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.jobType").value("REPORT_GENERATION"));
    }

    @Test
    void rejectsNullBytesIgnoreCaseSortAndExtremeScheduledAtWith400() throws Exception {
        // 1. Null bytes in name / DATA_SYNC payload
        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"bad\\u0000job\",\"jobType\":\"DATA_SYNC\",\"payload\":{\"source\":\"a\",\"destination\":\"b\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"good-name\",\"jobType\":\"DATA_SYNC\",\"payload\":{\"source\":\"a\\u0000b\",\"destination\":\"c\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        // 2. ignorecase sort modifier on Instant field
        mockMvc.perform(get("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("sort", "createdAt,desc,ignorecase"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/schedules")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .param("sort", "nextRunAt,asc,ignorecase"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        // 3. Extreme DELAYED scheduledAt overflow
        mockMvc.perform(post("/api/v1/jobs")
                        .header(HttpHeaders.AUTHORIZATION, userAuth)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"overflow-delay\",\"jobType\":\"DATA_SYNC\",\"scheduleType\":\"DELAYED\",\"scheduledAt\":\"+1000000000-01-01T00:00:00Z\",\"payload\":{\"source\":\"a\",\"destination\":\"b\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    private static Map<String, Object> nestedMap(int levels) {
        Map<String, Object> leaf = new LinkedHashMap<>();
        leaf.put("leaf", "ok");
        Map<String, Object> current = leaf;
        for (int i = 1; i < levels; i++) {
            Map<String, Object> parent = new LinkedHashMap<>();
            parent.put("child", current);
            current = parent;
        }
        return current;
    }
}
