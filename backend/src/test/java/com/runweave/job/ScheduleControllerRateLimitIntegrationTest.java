package com.runweave.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.Role;
import com.runweave.common.security.DnsResolverGateway;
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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.InetAddress;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.rate-limit.schedule-create.max-requests=2",
        "runweave.rate-limit.schedule-create.window-seconds=60",
        "runweave.rate-limit.job-create.max-requests=5",
        "runweave.rate-limit.job-create.window-seconds=60"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class ScheduleControllerRateLimitIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private UserRepository userRepository;
    @Autowired private JwtService jwtService;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private StringRedisTemplate redisTemplate;
    @MockitoSpyBean private DnsResolverGateway dnsResolverGateway;

    private String userAToken;
    private String userBToken;

    @BeforeEach
    void setUp() throws Exception {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM job_schedules");
        jdbcTemplate.execute("DELETE FROM users");

        var keys = redisTemplate.keys("runweave:ratelimit:*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }

        User userA = new User();
        userA.setEmail("sched-rl-a-" + UUID.randomUUID() + "@runweave.io");
        userA.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        userA.setFullName("Schedule Limit A");
        userA.setRole(Role.USER);
        userA = userRepository.save(userA);
        userAToken = "Bearer " + jwtService.generateAccessToken(userA);

        User userB = new User();
        userB.setEmail("sched-rl-b-" + UUID.randomUUID() + "@runweave.io");
        userB.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        userB.setFullName("Schedule Limit B");
        userB.setRole(Role.USER);
        userB = userRepository.save(userB);
        userBToken = "Bearer " + jwtService.generateAccessToken(userB);

        doReturn(List.of(InetAddress.getByName("93.184.216.34")))
                .when(dnsResolverGateway).resolveAll(anyString(), any());
        clearInvocations(dnsResolverGateway);
    }

    @Test
    void enforcesDedicatedScheduleRateLimitBeforeDnsResolutionAndIsolatesJobBucketAndUsers() throws Exception {
        String body = objectMapper.writeValueAsString(Map.of(
                "name", "webhook-sched",
                "jobType", "HTTP_WEBHOOK",
                "cronExpression", "0 */5 * * * *",
                "timezone", "UTC",
                "payload", Map.of("url", "https://hooks.example.com/notify")
        ));

        // 1st and 2nd schedule creations succeed and resolve DNS
        mockMvc.perform(post("/api/v1/schedules")
                        .header("Authorization", userAToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated());
        mockMvc.perform(post("/api/v1/schedules")
                        .header("Authorization", userAToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated());
        verify(dnsResolverGateway, times(2)).resolveAll(anyString(), any());

        clearInvocations(dnsResolverGateway);

        // 3rd request exceeds schedule_create limit and MUST reject 429 before DNS resolution
        mockMvc.perform(post("/api/v1/schedules")
                        .header("Authorization", userAToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"));
        verify(dnsResolverGateway, never()).resolveAll(anyString(), any());

        // Job creation uses an independent bucket and remains unaffected for userA
        String jobBody = objectMapper.writeValueAsString(Map.of(
                "name", "sync-job",
                "jobType", "DATA_SYNC",
                "payload", Map.of("source", "orders", "destination", "warehouse", "recordCount", 10)
        ));
        mockMvc.perform(post("/api/v1/jobs")
                        .header("Authorization", userAToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jobBody))
                .andExpect(status().isCreated());

        // Separate user retains full schedule quota
        mockMvc.perform(post("/api/v1/schedules")
                        .header("Authorization", userBToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated());
    }
}
