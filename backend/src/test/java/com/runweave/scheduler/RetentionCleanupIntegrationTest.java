package com.runweave.scheduler;

import com.runweave.auth.RefreshTokenRepository;
import com.runweave.job.JobLogRepository;
import com.runweave.outbox.OutboxEventRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Testcontainers
@SpringBootTest
@ActiveProfiles("scheduler")
class RetentionCleanupIntegrationTest {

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
        registry.add("runweave.scheduler.initial-delay-ms", () -> 600_000);
        registry.add("runweave.retention.published-outbox-retention", () -> "P7D");
        registry.add("runweave.retention.job-log-retention", () -> "P30D");
        registry.add("runweave.retention.expired-refresh-token-retention", () -> "P7D");
        registry.add("runweave.retention.batch-size", () -> 500);
        registry.add("runweave.retention.max-batches-per-run", () -> 10);
    }

    @Autowired
    private RetentionCleanupService retentionCleanupService;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private JobLogRepository jobLogRepository;

    @Autowired
    private RefreshTokenRepository refreshTokenRepository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID userId;
    private UUID jobId;
    private UUID succeededExecutionId;
    private UUID failedExecutionId;
    private UUID runningExecutionId;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM artifacts");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM refresh_tokens");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");

        userId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO users (id, email, password_hash, full_name, role) VALUES (?, ?, ?, ?, ?)",
                userId, "retention-test@runweave.local", "$2a$10$hash", "Retention Tester", "USER"
        );

        String workerId = "worker-retention-test";
        jdbcTemplate.update(
                "INSERT INTO workers (id, hostname, status, max_concurrency, active_jobs) VALUES (?, ?, 'ACTIVE', 4, 1)",
                workerId, "localhost"
        );

        jobId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO jobs (id, created_by, name, job_type, payload, priority, status) " +
                "VALUES (?, ?, 'retention-job', 'DATA_SYNC', '{}'::jsonb, 'NORMAL', 'RUNNING')",
                jobId, userId
        );

        succeededExecutionId = UUID.randomUUID();
        failedExecutionId = UUID.randomUUID();
        runningExecutionId = UUID.randomUUID();

        insertExecution(succeededExecutionId, workerId, 1, 1, "SUCCEEDED");
        insertExecution(failedExecutionId, workerId, 2, 2, "FAILED");
        insertExecution(runningExecutionId, workerId, 3, 3, "RUNNING");
    }

    @Test
    void enforcesRetentionBoundariesAndPreservesActiveAndRunningRecords() {
        Instant now = Instant.parse("2026-04-01T12:00:00Z");

        UUID oldPublishedId = insertOutboxEvent("PUBLISHED", now.minus(Duration.ofDays(7)).minusSeconds(1));
        UUID boundaryPublishedId = insertOutboxEvent("PUBLISHED", now.minus(Duration.ofDays(7)));
        UUID recentPublishedId = insertOutboxEvent("PUBLISHED", now.minus(Duration.ofDays(3)));
        UUID oldPendingId = insertOutboxEvent("PENDING", now.minus(Duration.ofDays(30)));
        UUID oldProcessingId = insertOutboxEvent("PROCESSING", now.minus(Duration.ofDays(30)));
        UUID oldFailedId = insertOutboxEvent("FAILED", now.minus(Duration.ofDays(30)));

        long oldSucceededLogId = insertJobLog(succeededExecutionId, "old-succeeded", now.minus(Duration.ofDays(30)).minusSeconds(1));
        long oldFailedLogId = insertJobLog(failedExecutionId, "old-failed", now.minus(Duration.ofDays(31)));
        long boundarySucceededLogId = insertJobLog(succeededExecutionId, "boundary-succeeded", now.minus(Duration.ofDays(30)));
        long recentSucceededLogId = insertJobLog(succeededExecutionId, "recent-succeeded", now.minus(Duration.ofDays(5)));
        long oldRunningLogId = insertJobLog(runningExecutionId, "old-running", now.minus(Duration.ofDays(60)));

        UUID oldExpiredTokenId = insertRefreshToken(now.minus(Duration.ofDays(7)).minusSeconds(1));
        UUID boundaryExpiredTokenId = insertRefreshToken(now.minus(Duration.ofDays(7)));
        UUID recentlyExpiredTokenId = insertRefreshToken(now.minus(Duration.ofDays(1)));
        UUID activeTokenId = insertRefreshToken(now.plus(Duration.ofDays(7)));

        RetentionCleanupService.RetentionCleanupSummary summary = retentionCleanupService.runCleanup(now);

        assertThat(summary.failedCategories()).isZero();
        assertThat(summary.deletedOutboxEvents()).isEqualTo(1);
        assertThat(summary.deletedJobLogs()).isEqualTo(2);
        assertThat(summary.deletedRefreshTokens()).isEqualTo(1);

        assertThat(existsByUuid("outbox_events", oldPublishedId)).isFalse();
        assertThat(existsByUuid("outbox_events", boundaryPublishedId)).isTrue();
        assertThat(existsByUuid("outbox_events", recentPublishedId)).isTrue();
        assertThat(existsByUuid("outbox_events", oldPendingId)).isTrue();
        assertThat(existsByUuid("outbox_events", oldProcessingId)).isTrue();
        assertThat(existsByUuid("outbox_events", oldFailedId)).isTrue();

        assertThat(existsJobLog(oldSucceededLogId)).isFalse();
        assertThat(existsJobLog(oldFailedLogId)).isFalse();
        assertThat(existsJobLog(boundarySucceededLogId)).isTrue();
        assertThat(existsJobLog(recentSucceededLogId)).isTrue();
        assertThat(existsJobLog(oldRunningLogId)).isTrue();

        assertThat(existsByUuid("refresh_tokens", oldExpiredTokenId)).isFalse();
        assertThat(existsByUuid("refresh_tokens", boundaryExpiredTokenId)).isTrue();
        assertThat(existsByUuid("refresh_tokens", recentlyExpiredTokenId)).isTrue();
        assertThat(existsByUuid("refresh_tokens", activeTokenId)).isTrue();
    }

    @Test
    void deletesInBoundedBatchesAndRespectsMaxBatchesPerRun() {
        Instant now = Instant.parse("2026-04-01T12:00:00Z");

        for (int i = 0; i < 5; i++) {
            insertOutboxEvent("PUBLISHED", now.minus(Duration.ofDays(10 + i)));
            insertJobLog(succeededExecutionId, "batch-log-" + i, now.minus(Duration.ofDays(40 + i)));
            insertRefreshToken(now.minus(Duration.ofDays(10 + i)));
        }

        RetentionProperties smallBatchProps = new RetentionProperties(
                Duration.ofDays(7),
                Duration.ofDays(30),
                Duration.ofDays(7),
                2,
                1,
                300_000L
        );
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        RetentionCleanupService batchedService = new RetentionCleanupService(
                outboxEventRepository,
                jobLogRepository,
                refreshTokenRepository,
                smallBatchProps,
                transactionManager,
                meterRegistry
        );

        RetentionCleanupService.RetentionCleanupSummary first = batchedService.runCleanup(now);
        assertThat(first.deletedOutboxEvents()).isEqualTo(2);
        assertThat(first.deletedJobLogs()).isEqualTo(2);
        assertThat(first.deletedRefreshTokens()).isEqualTo(2);
        assertThat(countRows("outbox_events")).isEqualTo(3);
        assertThat(countRows("job_logs")).isEqualTo(3);
        assertThat(countRows("refresh_tokens")).isEqualTo(3);

        RetentionCleanupService.RetentionCleanupSummary second = batchedService.runCleanup(now);
        assertThat(second.deletedOutboxEvents()).isEqualTo(2);
        assertThat(second.deletedJobLogs()).isEqualTo(2);
        assertThat(second.deletedRefreshTokens()).isEqualTo(2);
        assertThat(countRows("outbox_events")).isEqualTo(1);
        assertThat(countRows("job_logs")).isEqualTo(1);
        assertThat(countRows("refresh_tokens")).isEqualTo(1);

        RetentionCleanupService.RetentionCleanupSummary third = batchedService.runCleanup(now);
        assertThat(third.deletedOutboxEvents()).isEqualTo(1);
        assertThat(third.deletedJobLogs()).isEqualTo(1);
        assertThat(third.deletedRefreshTokens()).isEqualTo(1);
        assertThat(countRows("outbox_events")).isZero();
        assertThat(countRows("job_logs")).isZero();
        assertThat(countRows("refresh_tokens")).isZero();
    }

    @Test
    void failureInOneCategoryIsIsolatedAndRecordedInMetricsWithoutBlockingOtherCategories() {
        Instant now = Instant.parse("2026-04-01T12:00:00Z");
        UUID expiredOutbox = insertOutboxEvent("PUBLISHED", now.minus(Duration.ofDays(10)));
        UUID expiredToken = insertRefreshToken(now.minus(Duration.ofDays(10)));
        long oldLog = insertJobLog(succeededExecutionId, "survives-due-to-error", now.minus(Duration.ofDays(45)));

        JobLogRepository failingJobLogRepo = mock(JobLogRepository.class);
        when(failingJobLogRepo.deleteLogsBatchBeforeExcludingRunning(any(), anyInt()))
                .thenThrow(new IllegalStateException("simulated db error on job_logs"));

        RetentionProperties props = new RetentionProperties(
                Duration.ofDays(7),
                Duration.ofDays(30),
                Duration.ofDays(7),
                100,
                5,
                300_000L
        );
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        RetentionCleanupService service = new RetentionCleanupService(
                outboxEventRepository,
                failingJobLogRepo,
                refreshTokenRepository,
                props,
                transactionManager,
                meterRegistry
        );

        RetentionCleanupService.RetentionCleanupSummary summary = service.runCleanup(now);

        assertThat(summary.failedCategories()).isEqualTo(1);
        assertThat(summary.deletedOutboxEvents()).isEqualTo(1);
        assertThat(summary.deletedJobLogs()).isZero();
        assertThat(summary.deletedRefreshTokens()).isEqualTo(1);

        assertThat(existsByUuid("outbox_events", expiredOutbox)).isFalse();
        assertThat(existsByUuid("refresh_tokens", expiredToken)).isFalse();
        assertThat(existsJobLog(oldLog)).isTrue();

        assertThat(meterRegistry.get("runweave.retention.cleanup.failures")
                .tag("category", RetentionCleanupService.CATEGORY_JOB_LOGS)
                .counter().count()).isEqualTo(1.0d);
        assertThat(meterRegistry.get("runweave.retention.cleanup.deleted")
                .tag("category", RetentionCleanupService.CATEGORY_OUTBOX)
                .counter().count()).isEqualTo(1.0d);
        assertThat(meterRegistry.get("runweave.retention.cleanup.deleted")
                .tag("category", RetentionCleanupService.CATEGORY_REFRESH_TOKENS)
                .counter().count()).isEqualTo(1.0d);
    }

    private void insertExecution(UUID execId, String workerId, long leaseEpoch, int attemptNumber, String status) {
        jdbcTemplate.update(
                "INSERT INTO job_executions (id, job_id, worker_id, lease_epoch, attempt_number, status) " +
                "VALUES (?, ?, ?, ?, ?, ?)",
                execId, jobId, workerId, leaseEpoch, attemptNumber, status
        );
    }

    private UUID insertOutboxEvent(String status, Instant ts) {
        UUID id = UUID.randomUUID();
        Timestamp timestamp = Timestamp.from(ts);
        Timestamp publishedAt = "PUBLISHED".equals(status) ? timestamp : null;
        jdbcTemplate.update(
                "INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, status, created_at, published_at) " +
                "VALUES (?, 'JOB', ?, 'JOB_READY', '{}'::jsonb, ?, ?, ?)",
                id, jobId, status, timestamp, publishedAt
        );
        return id;
    }

    private long insertJobLog(UUID executionId, String message, Instant loggedAt) {
        Long id = jdbcTemplate.queryForObject(
                "INSERT INTO job_logs (execution_id, level, message, logged_at) VALUES (?, 'INFO', ?, ?) RETURNING id",
                Long.class,
                executionId, message, Timestamp.from(loggedAt)
        );
        return id != null ? id : -1L;
    }

    private UUID insertRefreshToken(Instant expiresAt) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO refresh_tokens (id, user_id, token_hash, expires_at) VALUES (?, ?, ?, ?)",
                id, userId, id.toString().replace("-", "") + id.toString().replace("-", ""), Timestamp.from(expiresAt)
        );
        return id;
    }

    private boolean existsByUuid(String table, UUID id) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE id = ?", Integer.class, id);
        return count != null && count > 0;
    }

    private boolean existsJobLog(long id) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM job_logs WHERE id = ?", Integer.class, id);
        return count != null && count > 0;
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        return count != null ? count : 0;
    }
}
