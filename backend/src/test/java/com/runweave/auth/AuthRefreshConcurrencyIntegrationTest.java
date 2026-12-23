package com.runweave.auth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class AuthRefreshConcurrencyIntegrationTest {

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
        registry.add("runweave.rate-limit.auth.requests", () -> 500);
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private RefreshTokenRepository refreshTokenRepository;
    @Autowired private JwtService jwtService;
    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private StringRedisTemplate redisTemplate;

    @BeforeEach
    void clean() {
        jdbcTemplate.execute("DELETE FROM refresh_tokens");
        jdbcTemplate.execute("DELETE FROM users");
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();
    }

    @Test
    void concurrentRefreshRequestsAllowExactlyOneAtomicRotationAndReuseRevokesReplacementSession() throws Exception {
        String email = "concurrent-refresh-" + UUID.randomUUID() + "@runweave.io";
        String initialRefreshToken = registerAndLogin(email, "Password123!", "Refresh Racer");

        // Another user's session must remain isolated during reuse detection
        String otherEmail = "isolated-user-" + UUID.randomUUID() + "@runweave.io";
        String otherUserToken = registerAndLogin(otherEmail, "Password123!", "Other User");

        int concurrency = 8;
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch go = new CountDownLatch(1);
        List<Integer> statuses = Collections.synchronizedList(new ArrayList<>());
        List<String> rotatedTokens = Collections.synchronizedList(new ArrayList<>());

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < concurrency; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    MvcResult res = mockMvc.perform(post("/api/v1/auth/refresh")
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("""
                                            {"refreshToken":"%s"}
                                            """.formatted(initialRefreshToken)))
                            .andReturn();
                    statuses.add(res.getResponse().getStatus());
                    if (res.getResponse().getStatus() == 200) {
                        JsonNode node = objectMapper.readTree(res.getResponse().getContentAsString());
                        rotatedTokens.add(node.get("refreshToken").asText());
                    }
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

        assertThat(statuses.stream().filter(s -> s == 200).count()).isEqualTo(1);
        assertThat(statuses.stream().filter(s -> s == 401).count()).isEqualTo(concurrency - 1);
        assertThat(rotatedTokens).hasSize(1);
        assertThat(rotatedTokens.getFirst()).isNotEqualTo(initialRefreshToken);

        RefreshToken initialRow = refreshTokenRepository
                .findByTokenHash(jwtService.hashToken(initialRefreshToken))
                .orElseThrow();
        assertThat(initialRow.getRevokedAt()).isNotNull();

        // Sequentially replaying the revoked initial token still returns 401 and keeps the replacement revoked
        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(initialRefreshToken)))
                .andExpect(status().isUnauthorized());

        RefreshToken replacementRow = refreshTokenRepository
                .findByTokenHash(jwtService.hashToken(rotatedTokens.getFirst()))
                .orElseThrow();
        assertThat(replacementRow.getFamilyId()).isEqualTo(initialRow.getFamilyId());
        assertThat(replacementRow.getRevokedAt()).isNotNull();

        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(rotatedTokens.getFirst())))
                .andExpect(status().isUnauthorized());

        // Unrelated user session stays completely intact
        refreshExpectOk(otherUserToken);
    }

    @Test
    void tokenRotationReuseRevocationFamilyIsolationExpiredTokenAndLogoutBehavior() throws Exception {
        String userAEmail = "user-a-reuse-" + UUID.randomUUID() + "@runweave.io";
        String userBEmail = "user-b-isolated-" + UUID.randomUUID() + "@runweave.io";

        String userASession1T0 = registerAndLogin(userAEmail, "Password123!", "User A");
        String userASession2Token = loginOnly(userAEmail, "Password123!");
        String userBToken = registerAndLogin(userBEmail, "Password123!", "User B");

        // 1. Normal sequential rotation preserves family_id and revokes superseded tokens
        String userASession1T1 = refreshExpectOk(userASession1T0);
        String userASession1T2 = refreshExpectOk(userASession1T1);
        RefreshToken t0Row = refreshTokenRepository.findByTokenHash(jwtService.hashToken(userASession1T0)).orElseThrow();
        RefreshToken t1Row = refreshTokenRepository.findByTokenHash(jwtService.hashToken(userASession1T1)).orElseThrow();
        RefreshToken t2Row = refreshTokenRepository.findByTokenHash(jwtService.hashToken(userASession1T2)).orElseThrow();
        assertThat(t0Row.getRevokedAt()).isNotNull();
        assertThat(t1Row.getRevokedAt()).isNotNull();
        assertThat(t2Row.getRevokedAt()).isNull();
        assertThat(t1Row.getFamilyId()).isEqualTo(t0Row.getFamilyId());
        assertThat(t2Row.getFamilyId()).isEqualTo(t0Row.getFamilyId());

        // 2 & 3. Reusing old token T0 rejects with 401 and atomically revokes replacement T2 in that family
        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(userASession1T0)))
                .andExpect(status().isUnauthorized());

        RefreshToken t2AfterReuse = refreshTokenRepository.findByTokenHash(jwtService.hashToken(userASession1T2)).orElseThrow();
        assertThat(t2AfterReuse.getRevokedAt()).isNotNull();
        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(userASession1T2)))
                .andExpect(status().isUnauthorized());

        // 4. Isolation: User A's independent session 2 and User B's session stay active
        String userASession2Rotated = refreshExpectOk(userASession2Token);
        String userBRotated = refreshExpectOk(userBToken);

        // 5. Expired (non-revoked) token is rejected with 401 without revoking unrelated active sessions
        String expiredLoginToken = loginOnly(userAEmail, "Password123!");
        jdbcTemplate.update(
                "UPDATE refresh_tokens SET expires_at = clock_timestamp() - INTERVAL '1 hour' WHERE token_hash = ?",
                jwtService.hashToken(expiredLoginToken));
        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(expiredLoginToken)))
                .andExpect(status().isUnauthorized());
        String userASession2AfterExpiry = refreshExpectOk(userASession2Rotated);

        // 6. Logout revokes that token only; subsequent refresh returns 401 while other sessions continue working
        mockMvc.perform(post("/api/v1/auth/logout")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(userBRotated)))
                .andExpect(status().isNoContent());
        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(userBRotated)))
                .andExpect(status().isUnauthorized());
        refreshExpectOk(userASession2AfterExpiry);
    }

    private String registerAndLogin(String email, String password, String fullName) throws Exception {
        mockMvc.perform(post("/api/v1/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"%s","fullName":"%s"}
                                """.formatted(email, password, fullName)))
                .andExpect(status().isCreated());
        return loginOnly(email, password);
    }

    private String loginOnly(String email, String password) throws Exception {
        MvcResult loginResult = mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"email":"%s","password":"%s"}
                                """.formatted(email, password)))
                .andExpect(status().isOk())
                .andReturn();
        return objectMapper.readTree(loginResult.getResponse().getContentAsString()).get("refreshToken").asText();
    }

    private String refreshExpectOk(String refreshToken) throws Exception {
        MvcResult res = mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"refreshToken":"%s"}
                                """.formatted(refreshToken)))
                .andExpect(status().isOk())
                .andReturn();
        return objectMapper.readTree(res.getResponse().getContentAsString()).get("refreshToken").asText();
    }
}
