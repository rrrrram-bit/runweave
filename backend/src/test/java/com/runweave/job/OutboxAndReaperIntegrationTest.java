package com.runweave.job;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.*;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.OutboxPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("api")
class OutboxAndReaperIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void jwtProps(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
    }

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private JobLeaseService jobLeaseService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");
    }

    @Test
    void outboxClaimBatchUsesValidSqlAndClaimToken() {
        UUID jobId = UUID.randomUUID();
        outboxPublisher.enqueueReady(jobId, JobPriority.HIGH, "JOB_ENQUEUE_READY");

        List<OutboxEvent> claimed = outboxEventRepository.claimBatch("dispatcher-test", 30, 10);
        assertThat(claimed).hasSize(1);
        OutboxEvent event = claimed.getFirst();
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PROCESSING);
        assertThat(event.getClaimToken()).isNotNull();

        // Stale claim token cannot finalize
        int wrongToken = outboxEventRepository.markPublished(event.getId(), "dispatcher-test", UUID.randomUUID());
        assertThat(wrongToken).isZero();

        // Matching claim token succeeds and clears claim_token
        int rightToken = outboxEventRepository.markPublished(event.getId(), "dispatcher-test", event.getClaimToken());
        assertThat(rightToken).isEqualTo(1);
    }

    @Test
    void twoStepReaperReclaimsExpiredLeaseAndSkipsRenewedLease() {
        User user = new User();
        user.setEmail("reaper-" + UUID.randomUUID() + "@runweave.io");
        user.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        user.setFullName("Reaper Tester");
        user.setRole(Role.USER);
        user = userRepository.save(user);

        String workerId = "worker-test-" + UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO workers (id, hostname, status, max_concurrency, active_jobs) VALUES (?, 'localhost', 'ACTIVE', 10, 1)",
                workerId
        );

        UUID leaseToken = UUID.randomUUID();
        Job job = new Job();
        job.setCreatedBy(user.getId());
        job.setName("Reaper Test Job");
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.RUNNING);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(3);
        job.setRetryCount(0);
        job.setLeaseOwner(workerId);
        job.setLeaseEpoch(1L);
        job.setLeaseToken(leaseToken);
        job.setLeaseExpiresAt(Instant.now().plusSeconds(60));
        job.setPayload(Map.of("k", "v"));
        job = jobRepository.save(job);

        UUID execId = UUID.randomUUID();
        JobExecution exec = new JobExecution();
        exec.setId(execId);
        exec.setJobId(job.getId());
        exec.setWorkerId(workerId);
        exec.setLeaseEpoch(1L);
        exec.setLeaseToken(leaseToken);
        exec.setAttemptNumber(1);
        exec.setStatus(ExecutionStatus.RUNNING);
        executionRepository.save(exec);

        jdbcTemplate.update("UPDATE jobs SET active_execution_id = ? WHERE id = ?", execId, job.getId());

        // 1. Lease is still valid -> Reaper must NOT reclaim
        JobLeaseService.ReclaimResult validResult = jobLeaseService.tryReclaimExpiredLease(
                job.getId(), execId, 1L, Instant.now().plusSeconds(10));
        assertThat(validResult.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.STILL_VALID);
        assertThat(validResult.authoritativeLeaseExpiresAt()).isNotNull();

        // 2. Expire the lease in DB -> Reaper MUST reclaim atomically
        jdbcTemplate.update(
                "UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                job.getId()
        );
        JobLeaseService.ReclaimResult reclaimed = jobLeaseService.tryReclaimExpiredLease(
                job.getId(), execId, 1L, Instant.now().plusSeconds(10));
        assertThat(reclaimed.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);

        Job updatedJob = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(updatedJob.getStatus()).isEqualTo(JobStatus.RETRY_SCHEDULED);
        assertThat(updatedJob.getRetryCount()).isEqualTo(1);
        assertThat(updatedJob.getActiveExecutionId()).isNull();

        JobExecution updatedExec = executionRepository.findById(execId).orElseThrow();
        assertThat(updatedExec.getStatus()).isEqualTo(ExecutionStatus.TIMED_OUT);
    }
}
