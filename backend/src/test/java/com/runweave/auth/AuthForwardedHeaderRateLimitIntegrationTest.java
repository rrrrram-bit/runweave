package com.runweave.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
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
import java.util.Objects;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.rate-limit.trust-forwarded-headers=true",
        "runweave.rate-limit.trusted-proxy-cidrs=172.18.0.0/24,127.0.0.1/32",
        "runweave.rate-limit.login.max-requests=2",
        "runweave.rate-limit.login.window-seconds=60"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class AuthForwardedHeaderRateLimitIntegrationTest {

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
    @Autowired private ObjectMapper objectMapper;
    @Autowired private StringRedisTemplate redisTemplate;

    @BeforeEach
    void flushRedis() {
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();
    }

    @Test
    void rateLimitsByForwardedClientIpFromTrustedProxyAndIgnoresUntrustedPeerSpoofing() throws Exception {
        String body = objectMapper.writeValueAsString(Map.of(
                "email", "nonexistent@runweave.local",
                "password", "wrong-password-value"
        ));

        // 1. Trusted proxy (172.18.0.10) forwarding client A (198.51.100.11) isolates bucket to 198.51.100.11
        for (int i = 0; i < 2; i++) {
            mockMvc.perform(post("/api/v1/auth/login")
                            .with(req -> {
                                req.setRemoteAddr("172.18.0.10");
                                return req;
                            })
                            .header("X-Forwarded-For", "10.0.0.1, 198.51.100.11")
                            .header("X-Forwarded-Proto", "https")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body))
                    .andExpect(status().isUnauthorized());
        }
        mockMvc.perform(post("/api/v1/auth/login")
                        .with(req -> {
                            req.setRemoteAddr("172.18.0.10");
                            return req;
                        })
                        .header("X-Forwarded-For", "198.51.100.11")
                        .header("X-Forwarded-Proto", "https")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isTooManyRequests());

        // 2. Client B (198.51.100.12) behind the same trusted proxy still has its own independent bucket
        mockMvc.perform(post("/api/v1/auth/login")
                        .with(req -> {
                            req.setRemoteAddr("172.18.0.10");
                            return req;
                        })
                        .header("X-Forwarded-For", "198.51.100.12")
                        .header("X-Forwarded-Proto", "https")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isUnauthorized());

        // 3. Untrusted direct peer (203.0.113.77) rotating spoofed X-Forwarded-For cannot evade its own IP limit
        for (int i = 0; i < 2; i++) {
            String rotatingSpoofIp = "198.51.100." + (50 + i);
            mockMvc.perform(post("/api/v1/auth/login")
                            .with(req -> {
                                req.setRemoteAddr("203.0.113.77");
                                return req;
                            })
                            .header("X-Forwarded-For", rotatingSpoofIp)
                            .header("X-Real-IP", rotatingSpoofIp)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body))
                    .andExpect(status().isUnauthorized());
        }
        mockMvc.perform(post("/api/v1/auth/login")
                        .with(req -> {
                            req.setRemoteAddr("203.0.113.77");
                            return req;
                        })
                        .header("X-Forwarded-For", "198.51.100.99")
                        .header("X-Real-IP", "198.51.100.99")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isTooManyRequests());
    }
}
