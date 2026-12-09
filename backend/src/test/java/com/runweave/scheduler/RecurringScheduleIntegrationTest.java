package com.runweave.scheduler;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.*;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.JobSchedule;
import com.runweave.job.JobScheduleRepository;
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
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("scheduler")
class RecurringScheduleIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("runweave.scheduler.promote-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.reaper-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.reconcile-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.outbox-poll-interval-ms", () -> 600_000);
        registry.add("runweave.scheduler.initial-delay-ms", () -> 600_000);
    }

    @Autowired private RecurringScheduleService recurringScheduleService;
    @Autowired private JobScheduleRepository scheduleRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User testUser;

    @BeforeEach
    void cleanDb() {
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM job_schedules");
        jdbcTemplate.execute("DELETE FROM users");

        User u = new User();
        u.setEmail("sched-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Schedule Tester");
        u.setRole(Role.USER);
        testUser = userRepository.save(u);
    }

    @Test
    void skipPolicySpawnsZeroJobsAndAdvancesNextRunAtToFuture() {
        Instant now = Instant.parse("2026-12-08T10:05:30Z");
        Instant firstMissed = Instant.parse("2026-12-08T10:01:00Z");

        JobSchedule schedule = createSchedule("skip-sched", "0 * * * * *", "UTC", MisfirePolicy.SKIP, firstMissed);

        int spawned = recurringScheduleService.processDueSchedules(10, now);

        assertThat(spawned).isZero();
        assertThat(jobRepository.findAll()).isEmpty();
        JobSchedule updated = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(updated.getNextRunAt()).isEqualTo(Instant.parse("2026-12-08T10:06:00Z"));
    }

    @Test
    void fireOncePolicySpawnsLatestMissedOccurrenceAndAdvancesToFuture() {
        Instant now = Instant.parse("2026-12-08T10:05:30Z");
        Instant firstMissed = Instant.parse("2026-12-08T10:01:00Z");

        JobSchedule schedule = createSchedule("fire-once-sched", "0 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE, firstMissed);

        int spawned = recurringScheduleService.processDueSchedules(10, now);

        assertThat(spawned).isEqualTo(1);
        List<Job> jobs = jobRepository.findAll();
        assertThat(jobs).hasSize(1);
        Job job = jobs.getFirst();
        assertThat(job.getScheduleType()).isEqualTo(ScheduleType.RECURRING);
        assertThat(job.getStatus()).isEqualTo(JobStatus.QUEUED);
        assertThat(job.getScheduleId()).isEqualTo(schedule.getId());
        assertThat(job.getScheduledFor()).isEqualTo(Instant.parse("2026-12-08T10:05:00Z"));

        JobSchedule updated = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(updated.getLastRunAt()).isEqualTo(Instant.parse("2026-12-08T10:05:00Z"));
        assertThat(updated.getNextRunAt()).isEqualTo(Instant.parse("2026-12-08T10:06:00Z"));
        assertThat(outboxEventRepository.findAll()).hasSize(1);
    }

    @Test
    void catchUpPolicyCapsAt10PerPassAndContinuesOnNextPass() {
        Instant now = Instant.parse("2026-12-08T10:12:30Z");
        Instant firstMissed = Instant.parse("2026-12-08T10:00:00Z"); // 13 missed ticks (10:00..10:12)

        JobSchedule schedule = createSchedule("catchup-sched", "0 * * * * *", "UTC", MisfirePolicy.CATCH_UP, firstMissed);

        int pass1 = recurringScheduleService.processDueSchedules(10, now);
        assertThat(pass1).isEqualTo(10);
        JobSchedule afterPass1 = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(afterPass1.getNextRunAt()).isEqualTo(Instant.parse("2026-12-08T10:10:00Z"));

        int pass2 = recurringScheduleService.processDueSchedules(10, now);
        assertThat(pass2).isEqualTo(3);
        JobSchedule afterPass2 = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(afterPass2.getNextRunAt()).isEqualTo(Instant.parse("2026-12-08T10:13:00Z"));
        assertThat(jobRepository.findAll()).hasSize(13);
        assertThat(outboxEventRepository.findAll()).hasSize(13);
    }

    @Test
    void handlesTimezoneAndDaylightSavingSpringForwardTransition() {
        // America/New_York springs forward on 2026-03-08 at 02:00 -> 03:00
        ZoneId ny = ZoneId.of("America/New_York");
        Instant beforeDst = ZonedDateTime.of(2026, 3, 8, 1, 30, 0, 0, ny).toInstant();
        Instant now = ZonedDateTime.of(2026, 3, 8, 1, 30, 5, 0, ny).toInstant();

        JobSchedule schedule = createSchedule(
                "dst-sched", "0 30 * * * *", "America/New_York", MisfirePolicy.FIRE_ONCE, beforeDst);

        int spawned = recurringScheduleService.processDueSchedules(10, now);
        assertThat(spawned).isEqualTo(1);

        JobSchedule updated = scheduleRepository.findById(schedule.getId()).orElseThrow();
        // 02:30 does not exist on spring-forward day, so next occurrence must be 03:30 EDT (07:30 UTC)
        Instant expectedNext = ZonedDateTime.of(2026, 3, 8, 3, 30, 0, 0, ny).toInstant();
        assertThat(updated.getNextRunAt()).isEqualTo(expectedNext);
    }

    @Test
    void concurrentSchedulerInstancesDoNotDuplicateOccurrences() throws Exception {
        Instant now = Instant.parse("2026-12-08T10:01:00Z");
        for (int i = 0; i < 6; i++) {
            createSchedule("conc-" + i, "0 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE,
                    Instant.parse("2026-12-08T10:00:00Z"));
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate = new CountDownLatch(1);
        Future<Integer> f1 = pool.submit(() -> { gate.await(); return recurringScheduleService.processDueSchedules(10, now); });
        Future<Integer> f2 = pool.submit(() -> { gate.await(); return recurringScheduleService.processDueSchedules(10, now); });

        gate.countDown();
        int total = f1.get(10, TimeUnit.SECONDS) + f2.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        assertThat(total).isEqualTo(6);
        assertThat(jobRepository.findAll()).hasSize(6);
        assertThat(outboxEventRepository.findAll()).hasSize(6);
    }

    @Test
    void jobAndOutboxPersistenceRollBackTogetherOnFailure() {
        Instant now = Instant.parse("2026-12-08T10:01:00Z");
        Instant initialNextRun = Instant.parse("2026-12-08T10:00:00Z");
        JobSchedule schedule = createSchedule("rollback-sched", "0 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE, initialNextRun);

        OutboxPublisher failingOutbox = mock(OutboxPublisher.class);
        doThrow(new RuntimeException("Simulated outbox failure"))
                .when(failingOutbox).enqueueReady(any(), any(), any());

        RecurringScheduleService failingService = new RecurringScheduleService(
                scheduleRepository, jobRepository, failingOutbox);

        TransactionTemplate txTemplate = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> txTemplate.executeWithoutResult(status ->
                failingService.processDueSchedules(10, now)))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Simulated outbox failure");

        assertThat(jobRepository.findAll()).isEmpty();
        assertThat(outboxEventRepository.findAll()).isEmpty();
        JobSchedule unchanged = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(unchanged.getNextRunAt()).isEqualTo(initialNextRun);
        assertThat(unchanged.getLastRunAt()).isNull();
    }

    @Test
    void skipPolicyHandlesProlongedHighFrequencyOutage() {
        Instant firstMissed = Instant.parse("2025-01-01T00:00:00Z");
        Instant now = Instant.parse("2026-12-08T10:05:32Z"); // ~2 years of 1-second ticks (>60M occurrences)

        JobSchedule schedule = createSchedule("long-skip", "* * * * * *", "UTC", MisfirePolicy.SKIP, firstMissed);

        int spawned = recurringScheduleService.processDueSchedules(10, now);

        assertThat(spawned).isZero();
        assertThat(jobRepository.findAll()).isEmpty();
        JobSchedule updated = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(updated.getNextRunAt()).isEqualTo(Instant.parse("2026-12-08T10:05:33Z"));
    }

    @Test
    void fireOncePolicyHandlesProlongedHighFrequencyOutage() {
        Instant firstMissed = Instant.parse("2025-01-01T00:00:00Z");
        Instant now = Instant.parse("2026-12-08T10:05:33Z"); // ~2 years of 5-second ticks

        JobSchedule schedule = createSchedule("long-fire-once", "*/5 * * * * *", "UTC", MisfirePolicy.FIRE_ONCE, firstMissed);

        int spawned = recurringScheduleService.processDueSchedules(10, now);

        assertThat(spawned).isEqualTo(1);
        List<Job> jobs = jobRepository.findAll();
        assertThat(jobs).hasSize(1);
        assertThat(jobs.getFirst().getScheduledFor()).isEqualTo(Instant.parse("2026-12-08T10:05:30Z"));

        JobSchedule updated = scheduleRepository.findById(schedule.getId()).orElseThrow();
        assertThat(updated.getLastRunAt()).isEqualTo(Instant.parse("2026-12-08T10:05:30Z"));
        assertThat(updated.getNextRunAt()).isEqualTo(Instant.parse("2026-12-08T10:05:35Z"));
    }

    private JobSchedule createSchedule(String name, String cron, String tz, MisfirePolicy policy, Instant nextRunAt) {
        JobSchedule s = new JobSchedule();
        s.setCreatedBy(testUser.getId());
        s.setName(name);
        s.setJobType(JobType.DATA_SYNC);
        s.setPriority(JobPriority.NORMAL);
        s.setCronExpression(cron);
        s.setTimezone(tz);
        s.setMisfirePolicy(policy);
        s.setPayload(Map.of("env", "test"));
        s.setActive(true);
        s.setNextRunAt(nextRunAt);
        return scheduleRepository.save(s);
    }
}
