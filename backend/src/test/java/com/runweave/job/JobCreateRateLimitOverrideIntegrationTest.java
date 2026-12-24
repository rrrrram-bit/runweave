package com.runweave.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.Role;
import org.junit.jupiter.api.BeforeEach;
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

import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.rate-limit.job-create.max-requests=75",
        "runweave.rate-limit.job-create.window-seconds=120"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class JobCreateRateLimitOverrideIntegrationTest {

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
    @Autowired private RunWeaveProperties properties;
    @Autowired private JwtService jwtService;
    @Autowired private UserRepository userRepository;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private ObjectMapper objectMapper;

    private String userToken;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM job_schedules");
        jdbcTemplate.execute("DELETE FROM users");
        Set<String> keys = redisTemplate.keys("runweave:ratelimit:*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }

        User user = new User();
        user.setEmail("bench-rate-" + UUID.randomUUID() + "@runweave.io");
        user.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        user.setFullName("Benchmark Rate Tester");
        user.setRole(Role.USER);
        user = userRepository.save(user);
        userToken = "Bearer " + jwtService.generateAccessToken(user);
    }

    @Test
    void jobCreateOverrideAppliesWithoutWeakeningAuthOrScheduleLimits() throws Exception {
        assertThat(properties.rateLimit().jobCreate().maxRequests()).isEqualTo(75);
        assertThat(properties.rateLimit().jobCreate().windowSeconds()).isEqualTo(120);

        // Auth and schedule limits remain at their strict production defaults
        assertThat(properties.rateLimit().register().maxRequests()).isEqualTo(5);
        assertThat(properties.rateLimit().login().maxRequests()).isEqualTo(10);
        assertThat(properties.rateLimit().refresh().maxRequests()).isEqualTo(20);
        assertThat(properties.rateLimit().effectiveScheduleCreate().maxRequests()).isEqualTo(30);

        // Requests beyond the default 60 limit succeed up to the configured 75 cap
        for (int i = 1; i <= 75; i++) {
            String body = objectMapper.writeValueAsString(Map.of(
                    "name", "bench-override-" + i,
                    "jobType", "DATA_SYNC",
                    "payload", Map.of("source", "bench-src", "destination", "bench-dst")
            ));
            mockMvc.perform(post("/api/v1/jobs")
                            .header("Authorization", userToken)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body))
                    .andExpect(status().isCreated());
        }

        // The 76th request is rejected with 429 Too Many Requests
        String overLimitBody = objectMapper.writeValueAsString(Map.of(
                "name", "bench-override-76",
                "jobType", "DATA_SYNC",
                "payload", Map.of("source", "bench-src", "destination", "bench-dst")
        ));
        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", userToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(overLimitBody))
                .andExpect(status().isTooManyRequests());
    }
}
