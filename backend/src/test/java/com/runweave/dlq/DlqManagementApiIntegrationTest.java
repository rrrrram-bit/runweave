package com.runweave.dlq;

import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.scheduler.OutboxDispatcher;
import com.runweave.worker.ClaimedJob;
import com.runweave.worker.JobClaimService;
import com.runweave.worker.Worker;
import com.runweave.worker.WorkerRepository;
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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
class DlqManagementApiIntegrationTest {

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
    @MockitoSpyBean private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private DeadLetterJobRepository dlqRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private OutboxDispatcher outboxDispatcher;
    @Autowired private JobClaimService jobClaimService;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User adminUser;
    private User regularUser;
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

        adminUser = saveUser("admin-dlq-" + UUID.randomUUID() + "@runweave.io", Role.ADMIN);
        regularUser = saveUser("user-dlq-" + UUID.randomUUID() + "@runweave.io", Role.USER);
        adminToken = "Bearer " + jwtService.generateAccessToken(adminUser);
        userToken = "Bearer " + jwtService.generateAccessToken(regularUser);
    }

    @Test
    void enforcesAdminAuthorizationAndHandlesEmptyListAndNotFound() throws Exception {
        UUID randomId = UUID.randomUUID();

        // Unauthenticated -> 401
        mockMvc.perform(get("/api/v1/dlq"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/dlq/{dlqId}", randomId))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", randomId))
                .andExpect(status().isUnauthorized());

        // USER -> 403
        mockMvc.perform(get("/api/v1/dlq")
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api/v1/dlq/{dlqId}", randomId)
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", randomId)
                        .header(HttpHeaders.AUTHORIZATION, userToken))
                .andExpect(status().isForbidden());

        // ADMIN empty list -> 200
        mockMvc.perform(get("/api/v1/dlq")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.entries", hasSize(0)))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.totalElements").value(0))
                .andExpect(jsonPath("$.totalPages").value(0))
                .andExpect(jsonPath("$.hasNext").value(false));

        // ADMIN missing detail & replay -> 404
        mockMvc.perform(get("/api/v1/dlq/{dlqId}", randomId)
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isNotFound());
        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", randomId)
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isNotFound());
    }

    @Test
    void listsFiltersOrdersPaginatesAndValidatesPagination() throws Exception {
        Instant now = Instant.now();
        Instant older = now.minusSeconds(120);
        Instant tieTime = now.minusSeconds(30);

        Job jobOld = saveDeadLetterJob("dlq-old", 3, 3);
        Job jobTie1 = saveDeadLetterJob("dlq-tie-1", 3, 3);
        Job jobTie2 = saveDeadLetterJob("dlq-tie-2", 3, 3);
        Job jobResolved = saveDeadLetterJob("dlq-resolved", 3, 3);

        DeadLetterJob oldEntry = saveDlqEntry(jobOld, older, null, null, Map.of("jobId", jobOld.getId().toString()), "old failure");
        DeadLetterJob tieEntryA = saveDlqEntry(jobTie1, tieTime, null, null, Map.of("jobId", jobTie1.getId().toString()), "tie failure A");
        DeadLetterJob tieEntryB = saveDlqEntry(jobTie2, tieTime, null, null, Map.of("jobId", jobTie2.getId().toString()), "tie failure B");
        DeadLetterJob resolvedEntry = saveDlqEntry(jobResolved, now, now, adminUser.getId(), Map.of("jobId", jobResolved.getId().toString()), "resolved failure");

        List<String> expectedTieIds = List.of(tieEntryA.getId().toString(), tieEntryB.getId().toString())
                .stream()
                .sorted()
                .toList();

        // unresolvedOnly=true (default), page=0, size=2 -> tie-breakers first, then oldEntry
        mockMvc.perform(get("/api/v1/dlq")
                        .param("page", "0")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.entries", hasSize(2)))
                .andExpect(jsonPath("$.entries[*].id", contains(expectedTieIds.get(0), expectedTieIds.get(1))))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(2))
                .andExpect(jsonPath("$.totalElements").value(3))
                .andExpect(jsonPath("$.totalPages").value(2))
                .andExpect(jsonPath("$.hasNext").value(true));

        // Page 1
        mockMvc.perform(get("/api/v1/dlq")
                        .param("unresolvedOnly", "true")
                        .param("page", "1")
                        .param("size", "2")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.entries", hasSize(1)))
                .andExpect(jsonPath("$.entries[0].id").value(oldEntry.getId().toString()))
                .andExpect(jsonPath("$.hasNext").value(false));

        // unresolvedOnly=false -> includes resolvedEntry first (newest failedAt)
        mockMvc.perform(get("/api/v1/dlq")
                        .param("unresolvedOnly", "false")
                        .param("page", "0")
                        .param("size", "10")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.entries", hasSize(4)))
                .andExpect(jsonPath("$.entries[0].id").value(resolvedEntry.getId().toString()))
                .andExpect(jsonPath("$.entries[0].reprocessedBy").value(adminUser.getId().toString()))
                .andExpect(jsonPath("$.totalElements").value(4));

        // Invalid pagination -> 400 RFC 7807
        mockMvc.perform(get("/api/v1/dlq")
                        .param("page", "-1")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/dlq")
                        .param("size", "0")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/api/v1/dlq")
                        .param("size", "101")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void redactsSensitiveSnapshotAndFailureReasonAndOmitsStackTraceAndLeaseCredentials() throws Exception {
        Job job = saveDeadLetterJob("sensitive-hook", 3, 3);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("url", "https://hooks.example.com/events");
        payload.put("apiKey", "super-secret-api-key-123");
        payload.put("headers", Map.of(
                "Authorization", "Bearer top-secret-jwt-token",
                "X-Custom", "safe-value"
        ));

        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("jobId", job.getId().toString());
        snapshot.put("name", "sensitive-hook");
        snapshot.put("jobType", "HTTP_WEBHOOK");
        snapshot.put("priority", "HIGH");
        snapshot.put("scheduleType", "IMMEDIATE");
        snapshot.put("maxRetries", 3);
        snapshot.put("retryCount", 3);
        snapshot.put("timeoutMs", 30000);
        snapshot.put("payload", payload);
        snapshot.put("leaseToken", "leaked-lease-token-should-not-appear");
        snapshot.put("internalSecret", "non-allowlisted-secret");

        DeadLetterJob entry = saveDlqEntry(
                job,
                Instant.now(),
                null,
                null,
                snapshot,
                "Webhook failed with Authorization: Bearer secret-bearer-999 and password=mysecret"
        );

        MvcResult listResult = mockMvc.perform(get("/api/v1/dlq")
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.entries", hasSize(1)))
                .andExpect(jsonPath("$.entries[0].jobSnapshot.payload.apiKey").value("[REDACTED]"))
                .andExpect(jsonPath("$.entries[0].jobSnapshot.payload.headers.Authorization").value("[REDACTED]"))
                .andExpect(jsonPath("$.entries[0].jobSnapshot.payload.headers.X-Custom").value("safe-value"))
                .andExpect(jsonPath("$.entries[0].jobSnapshot.leaseToken").doesNotExist())
                .andExpect(jsonPath("$.entries[0].jobSnapshot.internalSecret").doesNotExist())
                .andExpect(jsonPath("$.entries[0].stackTrace").doesNotExist())
                .andExpect(jsonPath("$.entries[0].failureReason", not(containsString("secret-bearer-999"))))
                .andExpect(jsonPath("$.entries[0].failureReason", not(containsString("mysecret"))))
                .andReturn();

        String listBody = listResult.getResponse().getContentAsString();
        assertThat(listBody).doesNotContain("super-secret-api-key-123");
        assertThat(listBody).doesNotContain("top-secret-jwt-token");
        assertThat(listBody).doesNotContain("leaked-lease-token-should-not-appear");
        assertThat(listBody).doesNotContain("non-allowlisted-secret");
        assertThat(listBody).doesNotContain("java.lang.RuntimeException: stacktrace-secret");

        MvcResult detailResult = mockMvc.perform(get("/api/v1/dlq/{dlqId}", entry.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(entry.getId().toString()))
                .andExpect(jsonPath("$.jobSnapshot.payload.apiKey").value("[REDACTED]"))
                .andExpect(jsonPath("$.jobSnapshot.payload.headers.Authorization").value("[REDACTED]"))
                .andExpect(jsonPath("$.jobSnapshot.leaseToken").doesNotExist())
                .andExpect(jsonPath("$.stackTrace").doesNotExist())
                .andReturn();

        String detailBody = detailResult.getResponse().getContentAsString();
        assertThat(detailBody).doesNotContain("super-secret-api-key-123");
        assertThat(detailBody).doesNotContain("top-secret-jwt-token");
        assertThat(detailBody).doesNotContain("secret-bearer-999");
        assertThat(detailBody).doesNotContain("java.lang.RuntimeException: stacktrace-secret");
    }

    @Test
    void replaysDeadLetterJobAtomicallyAndRejectsConflicts() throws Exception {
        Job job = saveDeadLetterJob("replay-target", 3, 3);
        DeadLetterJob entry = saveDlqEntry(job, Instant.now(), null, null, Map.of("jobId", job.getId().toString()), "exhausted");

        // Replay succeeds
        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", entry.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dlqId").value(entry.getId().toString()))
                .andExpect(jsonPath("$.jobId").value(job.getId().toString()))
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.reprocessedAt").isNotEmpty())
                .andExpect(jsonPath("$.reprocessedBy").value(adminUser.getId().toString()));

        Job updatedJob = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(updatedJob.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(updatedJob.getRetryCount()).isZero();
        assertThat(updatedJob.getNextRunAt()).isNull();
        assertThat(updatedJob.getActiveExecutionId()).isNull();
        assertThat(updatedJob.getLeaseOwner()).isNull();
        assertThat(updatedJob.getLeaseToken()).isNull();
        assertThat(updatedJob.getLeaseExpiresAt()).isNull();

        DeadLetterJob updatedDlq = dlqRepository.findById(entry.getId()).orElseThrow();
        assertThat(updatedDlq.getReprocessedAt()).isNotNull();
        assertThat(updatedDlq.getReprocessedBy()).isEqualTo(adminUser.getId());

        List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getAggregateId()).isEqualTo(job.getId());
        assertThat(outboxEvents.get(0).getEventType()).isEqualTo("JOB_REPLAY_ENQUEUE");
        assertThat(outboxEvents.get(0).getStatus().name()).isEqualTo("PENDING");

        // Already reprocessed -> 409
        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", entry.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());

        // Invalid job state -> 409
        Job queuedJob = saveDeadLetterJob("wrong-state", 3, 0);
        queuedJob.setStatus(JobStatus.QUEUED);
        queuedJob = jobRepository.save(queuedJob);
        DeadLetterJob wrongStateDlq = saveDlqEntry(queuedJob, Instant.now(), null, null, Map.of("jobId", queuedJob.getId().toString()), "err");

        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", wrongStateDlq.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());

        // Dirty lease fields -> 409
        Job dirtyLeaseJob = saveDeadLetterJob("dirty-lease", 3, 3);
        dirtyLeaseJob.setLeaseOwner("stale-worker");
        dirtyLeaseJob = jobRepository.save(dirtyLeaseJob);
        DeadLetterJob dirtyLeaseDlq = saveDlqEntry(dirtyLeaseJob, Instant.now(), null, null, Map.of("jobId", dirtyLeaseJob.getId().toString()), "err");

        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", dirtyLeaseDlq.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isConflict());
    }

    @Test
    void rollsBackDlqUpdateAndOutboxInsertWhenJobConditionalUpdateFails() throws Exception {
        Job job = saveDeadLetterJob("rollback-job", 3, 3);
        DeadLetterJob entry = saveDlqEntry(job, Instant.now(), null, null, Map.of("jobId", job.getId().toString()), "err");

        doReturn(0).when(jobRepository).markReplayedFromDlq(job.getId());
        try {
            mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", entry.getId())
                            .header(HttpHeaders.AUTHORIZATION, adminToken))
                    .andExpect(status().isConflict());
        } finally {
            reset(jobRepository);
        }

        DeadLetterJob reloadedDlq = dlqRepository.findById(entry.getId()).orElseThrow();
        assertThat(reloadedDlq.getReprocessedAt()).isNull();
        assertThat(reloadedDlq.getReprocessedBy()).isNull();
        assertThat(outboxEventRepository.findAll()).isEmpty();
    }

    @Test
    void preventsDuplicateConcurrentReplays() throws Exception {
        Job job = saveDeadLetterJob("concurrent-replay", 3, 3);
        DeadLetterJob entry = saveDlqEntry(job, Instant.now(), null, null, Map.of("jobId", job.getId().toString()), "err");

        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                futures.add(pool.submit(() -> {
                    startGate.await(5, TimeUnit.SECONDS);
                    return mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", entry.getId())
                                    .header(HttpHeaders.AUTHORIZATION, adminToken))
                            .andReturn()
                            .getResponse()
                            .getStatus();
                }));
            }
            startGate.countDown();

            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> future : futures) {
                statuses.add(future.get(15, TimeUnit.SECONDS));
            }
            assertThat(statuses).containsExactlyInAnyOrder(200, 409);
            assertThat(outboxEventRepository.findAll()).hasSize(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void preservesMonotonicAttemptNumbersAndHigherLeaseEpochAcrossDlqReplay() throws Exception {
        Job job = saveDeadLetterJob("attempt-continuity", 2, 2);
        job.setLeaseEpoch(4L);
        job = jobRepository.save(job);

        Worker worker = new Worker();
        worker.setId("worker-dlq-test-" + UUID.randomUUID());
        worker.setHostname("dlq-test-host");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(4);
        worker.setActiveJobs(0);
        worker.setVersion("1.0.0");
        worker.setRegisteredAt(Instant.now());
        worker.setLastHeartbeatAt(Instant.now());
        workerRepository.save(worker);

        JobExecution lastExec = null;
        for (int attempt = 1; attempt <= 4; attempt++) {
            JobExecution exec = new JobExecution();
            exec.setId(UUID.randomUUID());
            exec.setJobId(job.getId());
            exec.setAttemptNumber(attempt);
            exec.setWorkerId(worker.getId());
            exec.setLeaseEpoch((long) attempt);
            exec.setStatus(ExecutionStatus.FAILED);
            exec.setStartedAt(Instant.now().minusSeconds(60 - attempt));
            exec.setFinishedAt(Instant.now().minusSeconds(50 - attempt));
            exec.setErrorMessage("attempt " + attempt + " failed");
            lastExec = executionRepository.save(exec);
        }

        DeadLetterJob entry = saveDlqEntry(
                job,
                Instant.now(),
                null,
                null,
                Map.of("jobId", job.getId().toString()),
                "exhausted after 4 attempts",
                lastExec.getId(),
                4
        );

        // Replay via API
        mockMvc.perform(post("/api/v1/dlq/{dlqId}/replay", entry.getId())
                        .header(HttpHeaders.AUTHORIZATION, adminToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("QUEUED"));

        // Dispatch outbox event
        outboxDispatcher.dispatchPendingEvents();

        // Claim through existing worker claim path
        ClaimedJob claimed = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        assertThat(claimed.jobId()).isEqualTo(job.getId());
        assertThat(claimed.attemptNumber()).isEqualTo(5);
        assertThat(claimed.leaseEpoch()).isEqualTo(5L);

        Job reloadedJob = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(reloadedJob.getRetryCount()).isZero();
        assertThat(reloadedJob.getMaxRetries()).isEqualTo(2);
        assertThat(reloadedJob.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(reloadedJob.getLeaseEpoch()).isEqualTo(5L);
    }

    private User saveUser(String email, Role role) {
        User user = new User();
        user.setEmail(email);
        user.setFullName(role.name() + " User");
        user.setPasswordHash("hashed-password");
        user.setRole(role);
        return userRepository.save(user);
    }

    private Job saveDeadLetterJob(String name, int maxRetries, int retryCount) {
        Job job = new Job();
        job.setName(name);
        job.setJobType(JobType.HTTP_WEBHOOK);
        job.setPriority(JobPriority.HIGH);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setStatus(JobStatus.DEAD_LETTER);
        job.setMaxRetries(maxRetries);
        job.setRetryCount(retryCount);
        job.setTimeoutMs(30000);
        job.setPayload(Map.of("url", "https://example.com/hook"));
        job.setCreatedBy(regularUser.getId());
        return jobRepository.save(job);
    }

    private DeadLetterJob saveDlqEntry(
            Job job,
            Instant failedAt,
            Instant reprocessedAt,
            UUID reprocessedBy,
            Map<String, Object> snapshot,
            String failureReason
    ) {
        return saveDlqEntry(job, failedAt, reprocessedAt, reprocessedBy, snapshot, failureReason, null, 4);
    }

    private DeadLetterJob saveDlqEntry(
            Job job,
            Instant failedAt,
            Instant reprocessedAt,
            UUID reprocessedBy,
            Map<String, Object> snapshot,
            String failureReason,
            UUID lastExecutionId,
            int totalAttempts
    ) {
        DeadLetterJob entry = new DeadLetterJob();
        entry.setJobId(job.getId());
        entry.setLastExecutionId(lastExecutionId);
        entry.setJobSnapshot(snapshot);
        entry.setFailureReason(failureReason);
        entry.setStackTrace("java.lang.RuntimeException: stacktrace-secret");
        entry.setTotalAttempts(totalAttempts);
        entry.setFailedAt(failedAt);
        entry.setReprocessedAt(reprocessedAt);
        entry.setReprocessedBy(reprocessedBy);
        return dlqRepository.save(entry);
    }
}
