package com.runweave.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.WorkerStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpHeaders;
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

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class WorkerMonitoringApiIntegrationTest {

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
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private ObjectMapper objectMapper;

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

        User admin = saveUser("admin-workers-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);
        User regular = saveUser("user-workers-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminToken = "Bearer " + jwtService.generateAccessToken(admin);
        userToken = "Bearer " + jwtService.generateAccessToken(regular);
    }

    @Test
    void enforcesAdminAuthorizationAndHandlesEmptyListAndNotFound() throws Exception {
        // Unauthenticated -> 401
        mockMvc.perform(get("/api/v1/workers"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/workers/{id}", "missing-worker"))
                .andExpect(status().isUnauthorized());

        // USER -> 403
        mockMvc.perform(get("/api/v1/workers")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/workers/{id}", "missing-worker")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());

        // ADMIN empty list -> 200
        mockMvc.perform(get("/api/v1/workers")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workers", hasSize(0)))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.totalElements").value(0))
                .andExpect(jsonPath("$.totalPages").value(0))
                .andExpect(jsonPath("$.hasNext").value(false));

        // ADMIN unknown worker -> 404
        mockMvc.perform(get("/api/v1/workers/{id}", "nonexistent-worker")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isNotFound());
    }

    @Test
    void listsWorkersWithDeterministicOrderingPaginationAndValidation() throws Exception {
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        Instant latest = dbNow.minusSeconds(2);
        Instant older = dbNow.minusSeconds(15);
        Instant oldest = dbNow.minusSeconds(60);

        // Two workers share exact same latest timestamp to verify id ASC tie-breaking
        insertWorker("worker-b", "host-b", WorkerStatus.ACTIVE, 10, 3, "1.0.0", latest, dbNow.minusSeconds(300));
        insertWorker("worker-a", "host-a", WorkerStatus.ACTIVE, 10, 10, "1.0.0", latest, dbNow.minusSeconds(300));
        insertWorker("worker-c", "host-c", WorkerStatus.DRAINING, 8, 2, "1.0.0", older, dbNow.minusSeconds(300));
        insertWorker("worker-d", "host-d", WorkerStatus.OFFLINE, 4, 0, "1.0.0", oldest, dbNow.minusSeconds(300));

        // Page 0 (size 2) -> [worker-a, worker-b]
        mockMvc.perform(get("/api/v1/workers")
                        .param("page", "0")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workers", hasSize(2)))
                .andExpect(jsonPath("$.workers[*].id", contains("worker-a", "worker-b")))
                .andExpect(jsonPath("$.workers[0].availableCapacity").value(0))
                .andExpect(jsonPath("$.workers[1].availableCapacity").value(7))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(2))
                .andExpect(jsonPath("$.totalElements").value(4))
                .andExpect(jsonPath("$.totalPages").value(2))
                .andExpect(jsonPath("$.hasNext").value(true));

        // Page 1 (size 2) -> [worker-c, worker-d]
        mockMvc.perform(get("/api/v1/workers")
                        .param("page", "1")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workers", hasSize(2)))
                .andExpect(jsonPath("$.workers[*].id", contains("worker-c", "worker-d")))
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.hasNext").value(false));

        // Invalid page / size -> 400 ProblemDetail
        mockMvc.perform(get("/api/v1/workers")
                        .param("page", "-1")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/workers")
                        .param("size", "0")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/workers")
                        .param("size", "101")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void computesHeartbeatHealthAndAvailableCapacityFromPostgresWithoutMutatingStatus() throws Exception {
        Instant dbNow = workerRepository.currentDatabaseTimestamp();
        Instant fresh = dbNow.minusSeconds(5);
        Instant stale = dbNow.minusSeconds(120); // TTL is 30s

        insertWorker("active-fresh", "h1", WorkerStatus.ACTIVE, 10, 4, "1.2.0", fresh, dbNow.minusSeconds(600));
        insertWorker("active-stale", "h2", WorkerStatus.ACTIVE, 10, 10, "1.2.0", stale, dbNow.minusSeconds(600));
        insertWorker("draining-fresh", "h3", WorkerStatus.DRAINING, 6, 2, "1.2.0", fresh, dbNow.minusSeconds(600));
        insertWorker("offline-recent", "h4", WorkerStatus.OFFLINE, 8, 0, "1.2.0", fresh, dbNow.minusSeconds(600));

        // ACTIVE + fresh -> healthy
        mockMvc.perform(get("/api/v1/workers/{id}", "active-fresh")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.maxConcurrency").value(10))
                .andExpect(jsonPath("$.activeJobs").value(4))
                .andExpect(jsonPath("$.availableCapacity").value(6))
                .andExpect(jsonPath("$.heartbeatAgeSeconds", allOf(greaterThanOrEqualTo(0), lessThanOrEqualTo(15))))
                .andExpect(jsonPath("$.heartbeatHealthy").value(true));

        // ACTIVE + stale -> unhealthy, status remains ACTIVE
        mockMvc.perform(get("/api/v1/workers/{id}", "active-stale")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.availableCapacity").value(0))
                .andExpect(jsonPath("$.heartbeatAgeSeconds", greaterThanOrEqualTo(120)))
                .andExpect(jsonPath("$.heartbeatHealthy").value(false));

        // DRAINING + fresh -> healthy
        mockMvc.perform(get("/api/v1/workers/{id}", "draining-fresh")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DRAINING"))
                .andExpect(jsonPath("$.availableCapacity").value(4))
                .andExpect(jsonPath("$.heartbeatHealthy").value(true));

        // OFFLINE + recent -> unhealthy regardless of heartbeat age
        mockMvc.perform(get("/api/v1/workers/{id}", "offline-recent")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("OFFLINE"))
                .andExpect(jsonPath("$.availableCapacity").value(8))
                .andExpect(jsonPath("$.heartbeatHealthy").value(false));
    }

    @Test
    void promotedUserGetsAdminAccessToWorkersAfterRelogin() throws Exception {
        String email = "promoted-" + UUID.randomUUID() + "@runweave.io";
        String password = "StrongPassword123!";

        // 1. Register -> always USER
        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"%s","fullName":"Promoted Operator"}
                                """.formatted(email, password)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.role").value("USER"));

        // 2. Login as USER -> 403 on /api/v1/workers (also verify loopback Origin header is allowed on login)
        String userLoginJson = mockMvc.perform(post("/api/v1/auth/login")
                        .header(HttpHeaders.ORIGIN, "http://127.0.0.1:5173")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"%s"}
                                """.formatted(email, password)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.user.role").value("USER"))
                .andReturn().getResponse().getContentAsString();

        JsonNode userLoginNode = objectMapper.readTree(userLoginJson);
        String userAccess = userLoginNode.get("accessToken").asText();
        String userRefresh = userLoginNode.get("refreshToken").asText();

        mockMvc.perform(get("/api/v1/workers")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userAccess))
                .andExpect(status().isForbidden());

        // 3. Promote to ADMIN in PostgreSQL
        jdbcTemplate.update("UPDATE users SET role = 'ADMIN' WHERE email = ?", email);

        // 4. Logout and log back in -> ADMIN role in response & JWT grants 200 on /api/v1/workers
        mockMvc.perform(post("/api/v1/auth/logout")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userAccess)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(userRefresh)))
                .andExpect(status().isNoContent());

        String adminLoginJson = mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"%s"}
                                """.formatted(email, password)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.user.role").value("ADMIN"))
                .andReturn().getResponse().getContentAsString();

        String adminAccess = objectMapper.readTree(adminLoginJson).get("accessToken").asText();
        mockMvc.perform(get("/api/v1/workers")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminAccess)
                        .header("Origin", "http://127.0.0.1:5173"))
                .andExpect(status().isOk())
                .andExpect(header().string(
                        "Access-Control-Allow-Origin",
                        "http://127.0.0.1:5173"
                ))
                .andExpect(jsonPath("$.workers", hasSize(0)));
    }

    private User saveUser(String email, Role role) {
        User u = new User();
        u.setEmail(email);
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Tester");
        u.setRole(role);
        return userRepository.save(u);
    }

    private void insertWorker(
            String id,
            String hostname,
            WorkerStatus status,
            int maxConcurrency,
            int activeJobs,
            String version,
            Instant lastHeartbeatAt,
            Instant registeredAt
    ) {
        jdbcTemplate.update("""
                INSERT INTO workers (id, hostname, status, max_concurrency, active_jobs, version, last_heartbeat_at, registered_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                id,
                hostname,
                status.name(),
                maxConcurrency,
                activeJobs,
                version,
                Timestamp.from(lastHeartbeatAt),
                Timestamp.from(registeredAt)
        );
    }
}
