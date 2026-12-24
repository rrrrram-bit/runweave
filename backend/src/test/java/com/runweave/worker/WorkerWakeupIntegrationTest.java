package com.runweave.worker;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.common.redis.RedisKeys;
import com.runweave.job.Job;
import com.runweave.job.JobDtos;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobRepository;
import com.runweave.job.JobService;
import com.runweave.job.RedisQueueService;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.OutboxPublisher;
import com.runweave.outbox.WorkerWakeupPublisher;
import com.runweave.scheduler.OutboxDispatcher;
import com.runweave.worker.handler.JobExecutionContext;
import com.runweave.worker.handler.JobExecutionResult;
import com.runweave.worker.handler.JobHandler;
import com.runweave.worker.handler.JobHandlerRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Testcontainers
@SpringBootTest(properties = {
        "runweave.worker.max-concurrency=4",
        "runweave.worker.poll-interval-ms=30000",
        "runweave.worker.poll-initial-delay-ms=0",
        "runweave.worker.wakeup-enabled=true",
        "runweave.worker.heartbeat-initial-delay-ms=600000",
        "runweave.scheduler.initial-delay-ms=600000",
        "runweave.scheduler.outbox-poll-interval-ms=600000",
        "runweave.scheduler.promote-interval-ms=600000",
        "runweave.scheduler.reaper-interval-ms=600000",
        "runweave.scheduler.reconcile-interval-ms=600000"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("all")
class WorkerWakeupIntegrationTest {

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

    @Autowired private WorkerRegistrationService registrationService;
    @Autowired private WorkerPoller workerPoller;
    @Autowired private WorkerWakeupSubscriber wakeupSubscriber;
    @Autowired private WorkerWakeupPublisher wakeupPublisher;
    @Autowired private JobService jobService;
    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private JobLogService jobLogService;
    @Autowired private JobLeaseRenewalManager leaseRenewalManager;
    @Autowired private RedisQueueService redisQueueService;
    @Autowired private OutboxPublisher outboxPublisher;
    @Autowired private OutboxDispatcher outboxDispatcher;
    @Autowired private OutboxEventRepository outboxEventRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository executionRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private RunWeaveProperties properties;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private RedisConnectionFactory redisConnectionFactory;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private MeterRegistry meterRegistry;
    @Autowired private JdbcTemplate jdbcTemplate;

    private AuthenticatedUser authUser;
    private User entityUser;

    @BeforeEach
    void resetState() {
        workerPoller.stop();
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM users");
        jdbcTemplate.update("DELETE FROM workers WHERE id <> ?", registrationService.getWorkerId());
        jdbcTemplate.update("UPDATE workers SET status = 'ACTIVE', active_jobs = 0 WHERE id = ?",
                registrationService.getWorkerId());
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushAll();

        User u = new User();
        u.setEmail("wakeup-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Wakeup Tester");
        u.setRole(Role.USER);
        entityUser = userRepository.save(u);
        authUser = new AuthenticatedUser(entityUser.getId(), entityUser.getEmail(), Role.USER);
    }

    @AfterEach
    void stopPoller() {
        workerPoller.stop();
    }

    @Test
    void immediateWakeupClaimsAndCompletesJobWellBeforeLongFallbackInterval() throws Exception {
        awaitSubscriberListening(wakeupSubscriber);
        workerPoller.start();

        double beforeReceived = meterRegistry.get("runweave.worker.wakeup.received").counter().count();
        long startNanos = System.nanoTime();

        JobDtos.JobResponse created = jobService.createJob(
                authUser,
                new JobDtos.CreateJobRequest(
                        "wakeup-immediate-job",
                        JobType.DATA_SYNC,
                        JobPriority.HIGH,
                        ScheduleType.IMMEDIATE,
                        null,
                        1,
                        500L,
                        2.0,
                        30_000L,
                        Map.of("source", "crm", "destination", "warehouse", "recordCount", 10, "batchSize", 5)
                ),
                "wakeup-key-" + UUID.randomUUID()
        ).job();

        awaitJobStatus(created.id(), JobStatus.COMPLETED, 4_000L);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        // 30s fallback proves completion came from Redis Pub/Sub wake-up notification
        assertThat(elapsedMs).isLessThan(4_000L);
        assertThat(meterRegistry.get("runweave.worker.wakeup.received").counter().count())
                .isGreaterThanOrEqualTo(beforeReceived + 1.0);
        assertThat(meterRegistry.get("runweave.worker.poll.cycles")
                .tag("trigger", WorkerPoller.WakeupReason.WAKEUP.name())
                .counter()
                .count()).isGreaterThanOrEqualTo(1.0);
    }

    @Test
    void transactionalCoalescingPublishesOnceOnCommitAndZeroOnRollback() throws Exception {
        List<String> messages = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch committedWakeup = new CountDownLatch(1);
        RedisMessageListenerContainer listener = new RedisMessageListenerContainer();
        listener.setConnectionFactory(redisConnectionFactory);
        listener.addMessageListener((msg, pattern) -> {
            messages.add(new String(msg.getBody()));
            committedWakeup.countDown();
        }, ChannelTopic.of(RedisKeys.WORKER_WAKEUP_CHANNEL));
        listener.afterPropertiesSet();
        listener.start();
        try {
            TransactionTemplate tx = new TransactionTemplate(transactionManager);

            // 1. Rolled-back transaction must publish 0 wakeups
            tx.executeWithoutResult(status -> {
                outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.HIGH, "JOB_ENQUEUE_READY");
                outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.NORMAL, "JOB_ENQUEUE_READY");
                status.setRollbackOnly();
            });
            assertThat(messages).isEmpty();

            // 2. Committed transaction with multiple jobs coalesces into 1 wake-up notification
            tx.executeWithoutResult(status -> {
                for (int i = 0; i < 5; i++) {
                    outboxPublisher.enqueueReady(UUID.randomUUID(), JobPriority.NORMAL, "JOB_ENQUEUE_READY");
                }
            });
            assertThat(committedWakeup.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(messages).containsExactly(WorkerWakeupPublisher.SOURCE_AFTER_COMMIT);
        } finally {
            listener.stop();
            listener.destroy();
        }
    }

    @Test
    void outboxDispatcherCoalescesBackupWakeupsAcrossReadyBatch() throws Exception {
        List<String> messages = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch received = new CountDownLatch(1);
        RedisMessageListenerContainer listener = new RedisMessageListenerContainer();
        listener.setConnectionFactory(redisConnectionFactory);
        listener.addMessageListener((msg, pattern) -> {
            messages.add(new String(msg.getBody()));
            received.countDown();
        }, ChannelTopic.of(RedisKeys.WORKER_WAKEUP_CHANNEL));
        listener.afterPropertiesSet();
        listener.start();
        try {
            // Seed PENDING outbox events directly (simulating missed initial afterCommit wake-up)
            for (int i = 0; i < 5; i++) {
                OutboxEvent pending = new OutboxEvent();
                pending.setAggregateType("JOB");
                UUID jobId = UUID.randomUUID();
                pending.setAggregateId(jobId);
                pending.setEventType("JOB_ENQUEUE_READY");
                pending.setPayload(Map.of("jobId", jobId.toString(), "priority", JobPriority.HIGH.name()));
                outboxEventRepository.save(pending);
            }

            outboxDispatcher.dispatchPendingEvents();

            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(messages).containsExactly(WorkerWakeupPublisher.SOURCE_OUTBOX_DISPATCHER);
        } finally {
            listener.stop();
            listener.destroy();
        }
    }

    @Test
    void droppedPubSubNotificationStillRecoveredByFallbackPolling() throws Exception {
        RunWeaveProperties shortFallback = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(2, 50, 10_000, 30, 15_000, 60_000, 1_000, 500, false),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );
        WorkerPoller fallbackOnlyPoller = new WorkerPoller(
                registrationService, jobClaimService,
                new JobExecutionRunner(
                        new JobHandlerRegistry(List.of(fastSyncHandler())),
                        finalizer, jobLogService, leaseRenewalManager),
                shortFallback);

        // Insert directly into PostgreSQL so NO Redis Pub/Sub signal is ever emitted
        Job missedSignalJob = insertQueuedJob("missed-pubsub");

        fallbackOnlyPoller.start();
        try {
            awaitJobStatus(missedSignalJob.getId(), JobStatus.COMPLETED, 5_000L);
        } finally {
            fallbackOnlyPoller.stop();
        }
    }

    @Test
    void capacityReleaseDrainsQueuedBacklogUnderLongFallbackInterval() throws Exception {
        int maxConcurrency = 2;
        CountDownLatch twoRunning = new CountDownLatch(maxConcurrency);
        CountDownLatch releaseFirstTwo = new CountDownLatch(1);
        AtomicInteger started = new AtomicInteger();

        JobHandler gatedHandler = new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) throws InterruptedException {
                int idx = started.incrementAndGet();
                if (idx <= maxConcurrency) {
                    twoRunning.countDown();
                    releaseFirstTwo.await(5, TimeUnit.SECONDS);
                }
                return JobExecutionResult.success(Map.of("idx", idx));
            }
        };

        RunWeaveProperties longFallback = new RunWeaveProperties(
                properties.jwt(),
                new RunWeaveProperties.WorkerProperties(
                        maxConcurrency, 30_000, 10_000, 30, 15_000, 60_000, 2_000, 500, true),
                properties.scheduler(),
                properties.retry(),
                properties.rateLimit()
        );
        WorkerPoller saturatedPoller = new WorkerPoller(
                registrationService, jobClaimService,
                new JobExecutionRunner(new JobHandlerRegistry(List.of(gatedHandler)), finalizer, jobLogService, leaseRenewalManager),
                longFallback);

        List<Job> jobs = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            jobs.add(insertQueuedJob("cap-backlog-" + i));
        }

        saturatedPoller.start();
        try {
            assertThat(twoRunning.await(3, TimeUnit.SECONDS)).isTrue();
            releaseFirstTwo.countDown();
            for (Job job : jobs) {
                awaitJobStatus(job.getId(), JobStatus.COMPLETED, 4_000L);
            }
        } finally {
            releaseFirstTwo.countDown();
            saturatedPoller.stop();
        }
    }

    @Test
    void multipleWorkersReceivingSameWakeupClaimEachJobExactlyOnce() throws Exception {
        String worker2Id = "worker-2-" + UUID.randomUUID();
        Worker worker2 = new Worker();
        worker2.setId(worker2Id);
        worker2.setHostname("worker-2-host");
        worker2.setStatus(com.runweave.common.domain.WorkerStatus.ACTIVE);
        worker2.setMaxConcurrency(4);
        worker2.setActiveJobs(0);
        worker2.setRegisteredAt(Instant.now());
        worker2.setLastHeartbeatAt(Instant.now());
        workerRepository.save(worker2);

        WorkerRegistrationService worker2Reg = mock(WorkerRegistrationService.class);
        when(worker2Reg.getWorkerId()).thenReturn(worker2Id);
        when(worker2Reg.isRegistered()).thenReturn(true);
        when(worker2Reg.markOfflineIfIdle()).thenReturn(true);

        JobLeaseRenewalManager worker2LeaseRenewalManager = new JobLeaseRenewalManager(
                jobRepository, redisQueueService, properties, transactionManager);
        JobExecutionRunner worker2Runner = new JobExecutionRunner(
                new JobHandlerRegistry(List.of(fastSyncHandler())),
                finalizer, jobLogService, worker2LeaseRenewalManager);
        WorkerPoller worker2Poller = new WorkerPoller(
                worker2Reg, jobClaimService, worker2Runner, properties);
        WorkerWakeupSubscriber worker2Subscriber = new WorkerWakeupSubscriber(redisConnectionFactory, worker2Poller);

        awaitSubscriberListening(wakeupSubscriber);
        worker2Subscriber.start();
        awaitSubscriberListening(worker2Subscriber);

        workerPoller.start();
        worker2Poller.start();
        try {
            int jobCount = 12;
            List<UUID> jobIds = new ArrayList<>();
            for (int i = 0; i < jobCount; i++) {
                JobDtos.JobResponse created = jobService.createJob(
                        authUser,
                        new JobDtos.CreateJobRequest(
                                "multi-worker-wakeup-" + i,
                                JobType.DATA_SYNC,
                                JobPriority.NORMAL,
                                ScheduleType.IMMEDIATE,
                                null,
                                1,
                                500L,
                                2.0,
                                30_000L,
                                Map.of("source", "crm", "destination", "lake", "recordCount", 5, "batchSize", 5)
                        ),
                        null
                ).job();
                jobIds.add(created.id());
            }

            for (UUID jobId : jobIds) {
                awaitJobStatus(jobId, JobStatus.COMPLETED, 5_000L);
            }

            assertThat(executionRepository.findAll()).hasSize(jobCount)
                    .allSatisfy(exec -> assertThat(exec.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED));
            assertThat(workerRepository.findById(registrationService.getWorkerId()).orElseThrow().getActiveJobs())
                    .isZero();
            assertThat(workerRepository.findById(worker2Id).orElseThrow().getActiveJobs())
                    .isZero();
        } finally {
            worker2Subscriber.destroy();
            worker2Poller.stop();
            worker2LeaseRenewalManager.close();
            workerPoller.stop();
        }
    }

    private Job insertQueuedJob(String name) {
        Job job = new Job();
        job.setCreatedBy(entityUser.getId());
        job.setName(name);
        job.setJobType(JobType.DATA_SYNC);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setScheduleType(ScheduleType.IMMEDIATE);
        job.setMaxRetries(1);
        job.setInitialBackoffMs(500L);
        job.setBackoffMultiplier(2.0);
        job.setTimeoutMs(30_000L);
        job.setPayload(Map.of("source", "s", "destination", "d", "recordCount", 1, "batchSize", 1));
        return jobRepository.save(job);
    }

    private static JobHandler fastSyncHandler() {
        return new JobHandler() {
            @Override
            public JobType getSupportedType() {
                return JobType.DATA_SYNC;
            }

            @Override
            public JobExecutionResult execute(JobExecutionContext context) {
                return JobExecutionResult.success(Map.of("ok", true));
            }
        };
    }

    private void awaitSubscriberListening(WorkerWakeupSubscriber subscriber) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!subscriber.isListening() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(subscriber.isListening()).isTrue();
    }

    private void awaitJobStatus(UUID jobId, JobStatus expected, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            Job job = jobRepository.findById(jobId).orElseThrow();
            if (job.getStatus() == expected) {
                return;
            }
            Thread.onSpinWait();
        }
        Job latest = jobRepository.findById(jobId).orElseThrow();
        assertThat(latest.getStatus()).isEqualTo(expected);
    }
}
