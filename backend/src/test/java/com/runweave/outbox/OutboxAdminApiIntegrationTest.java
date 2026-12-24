package com.runweave.outbox;

import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.domain.Role;
import com.runweave.common.redis.RedisKeys;
import com.runweave.scheduler.OutboxDispatcher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.JdbcTemplate;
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

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.reset;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.scheduler.initial-delay-ms=600000",
        "runweave.worker.heartbeat-initial-delay-ms=600000",
        "runweave.worker.poll-initial-delay-ms=600000"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class OutboxAdminApiIntegrationTest {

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
    @MockitoSpyBean private OutboxEventRepository outboxEventRepository;
    @Autowired private OutboxDispatcher outboxDispatcher;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    private String adminToken;
    private String userToken;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM users");
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushAll();

        User admin = saveUser("admin-outbox-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);
        User regular = saveUser("user-outbox-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminToken = "Bearer " + jwtService.generateAccessToken(admin);
        userToken = "Bearer " + jwtService.generateAccessToken(regular);
    }

    @Test
    void enforcesAdminAuthorizationAndHandlesEmptyListAndNotFound() throws Exception {
        UUID randomId = UUID.randomUUID();

        // Unauthenticated -> 401
        mockMvc.perform(get("/api/v1/admin/outbox"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/admin/outbox/{eventId}", randomId))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", randomId))
                .andExpect(status().isUnauthorized());

        // USER -> 403
        mockMvc.perform(get("/api/v1/admin/outbox")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/admin/outbox/{eventId}", randomId)
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", randomId)
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());

        // ADMIN empty list -> 200
        mockMvc.perform(get("/api/v1/admin/outbox")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(0)))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.totalElements").value(0))
                .andExpect(jsonPath("$.totalPages").value(0))
                .andExpect(jsonPath("$.hasNext").value(false));

        // Missing detail & retry -> 404
        mockMvc.perform(get("/api/v1/admin/outbox/{eventId}", randomId)
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isNotFound());
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", randomId)
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isNotFound());
    }

    @Test
    void listsFiltersAllStatusesOrdersDeterministicallyPaginatesAndValidatesParams() throws Exception {
        Instant now = Instant.now();
        Instant tOld = now.minusSeconds(180);
        Instant tTie = now.minusSeconds(60);
        Instant tNew = now.minusSeconds(10);

        OutboxEvent pending = saveEvent(OutboxStatus.PENDING, 0, 10, tOld, null, null, null, null, Map.of("k", "pending"));
        OutboxEvent tieA = saveEvent(OutboxStatus.FAILED, 10, 10, tTie, "errA", null, null, null, Map.of("k", "tieA"));
        OutboxEvent tieB = saveEvent(OutboxStatus.FAILED, 10, 10, tTie, "errB", null, null, null, Map.of("k", "tieB"));
        OutboxEvent processing = saveEvent(OutboxStatus.PROCESSING, 2, 10, tNew.minusSeconds(5), null, UUID.randomUUID(), "disp-1", now.plusSeconds(30), Map.of("k", "proc"));
        OutboxEvent published = saveEvent(OutboxStatus.PUBLISHED, 1, 10, tNew, null, null, null, null, Map.of("k", "pub"));

        List<String> expectedTieIds = List.of(tieA.getId().toString(), tieB.getId().toString())
                .stream()
                .sorted()
                .toList();

        // Unfiltered page 0, size 3 -> published, processing, first tie-breaker
        mockMvc.perform(get("/api/v1/admin/outbox")
                        .param("page", "0")
                        .param("size", "3")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(3)))
                .andExpect(jsonPath("$.events[*].id", contains(
                        published.getId().toString(),
                        processing.getId().toString(),
                        expectedTieIds.get(0)
                )))
                .andExpect(jsonPath("$.totalElements").value(5))
                .andExpect(jsonPath("$.totalPages").value(2))
                .andExpect(jsonPath("$.hasNext").value(true));

        // Unfiltered page 1, size 3 -> second tie-breaker, pending
        mockMvc.perform(get("/api/v1/admin/outbox")
                        .param("page", "1")
                        .param("size", "3")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(2)))
                .andExpect(jsonPath("$.events[*].id", contains(
                        expectedTieIds.get(1),
                        pending.getId().toString()
                )))
                .andExpect(jsonPath("$.hasNext").value(false));

        // Status filters for all four OutboxStatus values
        mockMvc.perform(get("/api/v1/admin/outbox").param("status", "PENDING")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(1)))
                .andExpect(jsonPath("$.events[0].id").value(pending.getId().toString()));

        mockMvc.perform(get("/api/v1/admin/outbox").param("status", "PROCESSING")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(1)))
                .andExpect(jsonPath("$.events[0].id").value(processing.getId().toString()))
                .andExpect(jsonPath("$.events[0].claimToken").doesNotExist())
                .andExpect(jsonPath("$.events[0].lockedBy").value("disp-1"));

        mockMvc.perform(get("/api/v1/admin/outbox").param("status", "PUBLISHED")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(1)))
                .andExpect(jsonPath("$.events[0].id").value(published.getId().toString()));

        mockMvc.perform(get("/api/v1/admin/outbox").param("status", "FAILED")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(2)))
                .andExpect(jsonPath("$.events[*].id", contains(expectedTieIds.get(0), expectedTieIds.get(1))));

        // Validation errors -> 400 RFC 7807
        mockMvc.perform(get("/api/v1/admin/outbox").param("page", "-1")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/admin/outbox").param("size", "0")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/admin/outbox").param("size", "101")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/admin/outbox").param("status", "INVALID_STATUS")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void redactsNestedPayloadAndLastErrorAndOmitsClaimToken() throws Exception {
        UUID claimToken = UUID.randomUUID();
        Map<String, Object> nestedPayload = new LinkedHashMap<>();
        nestedPayload.put("jobId", UUID.randomUUID().toString());
        nestedPayload.put("apiKey", "raw-api-key-123");
        nestedPayload.put("headers", Map.of(
                "Authorization", "Bearer raw-bearer-token-456",
                "X-Trace", "ok"
        ));
        nestedPayload.put("targets", List.of(
                Map.of("secret", "nested-list-secret-789", "url", "https://example.com/1"),
                "Authorization: Bearer inline-list-bearer-000"
        ));

        OutboxEvent event = saveEvent(
                OutboxStatus.PROCESSING,
                3,
                10,
                Instant.now(),
                "Upstream failed with Authorization: Bearer err-secret-token and password=errpass",
                claimToken,
                "dispatcher-node-1",
                Instant.now().plusSeconds(30),
                nestedPayload
        );

        MvcResult listResult = mockMvc.perform(get("/api/v1/admin/outbox")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events", hasSize(1)))
                .andExpect(jsonPath("$.events[0].claimToken").doesNotExist())
                .andExpect(jsonPath("$.events[0].payload.apiKey").value("[REDACTED]"))
                .andExpect(jsonPath("$.events[0].payload.headers.Authorization").value("[REDACTED]"))
                .andExpect(jsonPath("$.events[0].payload.headers.X-Trace").value("ok"))
                .andExpect(jsonPath("$.events[0].payload.targets[0].secret").value("[REDACTED]"))
                .andExpect(jsonPath("$.events[0].lastError", not(containsString("err-secret-token"))))
                .andExpect(jsonPath("$.events[0].lastError", not(containsString("errpass"))))
                .andReturn();

        String listBody = listResult.getResponse().getContentAsString();
        assertThat(listBody).doesNotContain(claimToken.toString());
        assertThat(listBody).doesNotContain("raw-api-key-123");
        assertThat(listBody).doesNotContain("raw-bearer-token-456");
        assertThat(listBody).doesNotContain("nested-list-secret-789");
        assertThat(listBody).doesNotContain("inline-list-bearer-000");

        MvcResult detailResult = mockMvc.perform(get("/api/v1/admin/outbox/{eventId}", event.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(event.getId().toString()))
                .andExpect(jsonPath("$.claimToken").doesNotExist())
                .andExpect(jsonPath("$.payload.apiKey").value("[REDACTED]"))
                .andExpect(jsonPath("$.payload.targets[0].secret").value("[REDACTED]"))
                .andReturn();

        String detailBody = detailResult.getResponse().getContentAsString();
        assertThat(detailBody).doesNotContain(claimToken.toString());
        assertThat(detailBody).doesNotContain("raw-api-key-123");
        assertThat(detailBody).doesNotContain("inline-list-bearer-000");
    }

    @Test
    void retriesFailedEventPreservesIdentityAndLastErrorAndRejectsInvalidStates() throws Exception {
        UUID aggregateId = UUID.randomUUID();
        Map<String, Object> payload = Map.of("jobId", aggregateId.toString(), "priority", "HIGH");
        OutboxEvent failed = saveEvent(
                OutboxStatus.FAILED,
                10,
                10,
                Instant.now().minusSeconds(120),
                "Redis connection refused on attempt 10",
                null,
                null,
                null,
                payload
        );
        Instant originalCreatedAt = failed.getCreatedAt();

        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", failed.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(failed.getId().toString()))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.retryCount").value(0))
                .andExpect(jsonPath("$.nextAttemptAt").isNotEmpty());

        OutboxEvent reloaded = outboxEventRepository.findById(failed.getId()).orElseThrow();
        assertThat(reloaded.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(reloaded.getRetryCount()).isZero();
        assertThat(reloaded.getNextAttemptAt()).isAfter(originalCreatedAt);
        assertThat(reloaded.getAggregateType()).isEqualTo("JOB");
        assertThat(reloaded.getAggregateId()).isEqualTo(failed.getAggregateId());
        assertThat(reloaded.getEventType()).isEqualTo("JOB_ENQUEUE_READY");
        assertThat(reloaded.getPayload()).containsEntry("jobId", aggregateId.toString());
        assertThat(reloaded.getMaxRetries()).isEqualTo(10);
        assertThat(reloaded.getLastError()).isEqualTo("Redis connection refused on attempt 10");

        // Duplicate retry -> 409 (now PENDING)
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", failed.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());

        // PROCESSING -> 409
        UUID procClaim = UUID.randomUUID();
        OutboxEvent processing = saveEvent(OutboxStatus.PROCESSING, 1, 10, Instant.now(), null, procClaim, "disp-live", Instant.now().plusSeconds(30), payload);
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", processing.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());
        OutboxEvent reloadedProc = outboxEventRepository.findById(processing.getId()).orElseThrow();
        assertThat(reloadedProc.getStatus()).isEqualTo(OutboxStatus.PROCESSING);
        assertThat(reloadedProc.getClaimToken()).isEqualTo(procClaim);
        assertThat(reloadedProc.getLockedBy()).isEqualTo("disp-live");

        // PUBLISHED -> 409
        OutboxEvent published = saveEvent(OutboxStatus.PUBLISHED, 0, 10, Instant.now(), null, null, null, null, payload);
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", published.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());

        // Unexpected claim metadata on FAILED row -> 409
        OutboxEvent dirtyFailed = saveEvent(OutboxStatus.FAILED, 10, 10, Instant.now(), "err", UUID.randomUUID(), "stale-disp", Instant.now(), payload);
        mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", dirtyFailed.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());
    }

    @Test
    void rollsBackWhenConditionalRetryUpdateAffectsZeroRows() throws Exception {
        OutboxEvent failed = saveEvent(OutboxStatus.FAILED, 10, 10, Instant.now(), "err", null, null, null, Map.of("k", "v"));

        doReturn(Optional.empty()).when(outboxEventRepository).retryFailedEvent(failed.getId());
        try {
            mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", failed.getId())
                            .header(HttpHeaders.AUTHORIZATION, adminToken))
                    .andExpect(status().isConflict());
        } finally {
            reset(outboxEventRepository);
        }

        OutboxEvent reloaded = outboxEventRepository.findById(failed.getId()).orElseThrow();
        assertThat(reloaded.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(reloaded.getRetryCount()).isEqualTo(10);
    }

    @Test
    void handlesConcurrentRetriesAndDispatcherPublishAfterCommit() throws Exception {
        UUID jobId = UUID.randomUUID();
        OutboxEvent failed = saveEvent(
                OutboxStatus.FAILED,
                10,
                10,
                Instant.now().minusSeconds(60),
                "Transient Redis outage",
                null,
                null,
                null,
                Map.of("jobId", jobId.toString(), "priority", "HIGH")
        );

        CountDownLatch gate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                futures.add(pool.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return mockMvc.perform(post("/api/v1/admin/outbox/{eventId}/retry", failed.getId())
                                    .header(HttpHeaders.AUTHORIZATION, adminToken))
                            .andReturn()
                            .getResponse()
                            .getStatus();
                }));
            }
            gate.countDown();

            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> future : futures) {
                statuses.add(future.get(15, TimeUnit.SECONDS));
            }
            assertThat(statuses).containsExactlyInAnyOrder(200, 409);
        } finally {
            pool.shutdownNow();
        }

        CountDownLatch wakeupReceived = new CountDownLatch(1);
        RedisMessageListenerContainer listener = new RedisMessageListenerContainer();
        listener.setConnectionFactory(Objects.requireNonNull(redisTemplate.getConnectionFactory()));
        listener.addMessageListener((msg, pattern) -> wakeupReceived.countDown(),
                ChannelTopic.of(RedisKeys.WORKER_WAKEUP_CHANNEL));
        listener.afterPropertiesSet();
        listener.start();
        try {
            // Dispatch via existing OutboxDispatcher
            outboxDispatcher.dispatchPendingEvents();

            OutboxEvent published = outboxEventRepository.findById(failed.getId()).orElseThrow();
            assertThat(published.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
            assertThat(published.getPublishedAt()).isNotNull();
            assertThat(published.getClaimToken()).isNull();
            assertThat(wakeupReceived.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            listener.stop();
            listener.destroy();
        }
    }

    private User saveUser(String email, Role role) {
        User user = new User();
        user.setEmail(email);
        user.setFullName(role.name() + " User");
        user.setPasswordHash("hashed-password");
        user.setRole(role);
        return userRepository.save(user);
    }

    private OutboxEvent saveEvent(
            OutboxStatus status,
            int retryCount,
            int maxRetries,
            Instant createdAt,
            String lastError,
            UUID claimToken,
            String lockedBy,
            Instant lockedUntil,
            Map<String, Object> payload
    ) {
        OutboxEvent event = new OutboxEvent();
        event.setAggregateType("JOB");
        event.setAggregateId(UUID.randomUUID());
        event.setEventType("JOB_ENQUEUE_READY");
        event.setPayload(payload);
        event.setStatus(status);
        event.setRetryCount(retryCount);
        event.setMaxRetries(maxRetries);
        event.setNextAttemptAt(createdAt);
        event.setLastError(lastError);
        event.setClaimToken(claimToken);
        event.setLockedBy(lockedBy);
        event.setLockedUntil(lockedUntil);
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
