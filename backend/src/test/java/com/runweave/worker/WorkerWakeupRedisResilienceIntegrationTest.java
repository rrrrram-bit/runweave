package com.runweave.worker;

import com.runweave.RunWeaveApplication;
import com.runweave.auth.AuthenticatedUser;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.ScheduleType;
import com.runweave.job.Job;
import com.runweave.job.JobDtos;
import com.runweave.job.JobRepository;
import com.runweave.job.JobService;
import com.runweave.outbox.WorkerWakeupPublisher;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class WorkerWakeupRedisResilienceIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Test
    void contextStartsCleanlyWhenRedisIsUnavailableAtStartupAndCompletesJobsViaFallbackPolling() throws Exception {
        int unusedPort = findUnusedLocalPort();

        try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("all")
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.data.redis.host=127.0.0.1",
                        "--spring.data.redis.port=" + unusedPort,
                        "--spring.data.redis.timeout=200ms",
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef",
                        "--runweave.worker.wakeup-enabled=true",
                        "--runweave.worker.poll-interval-ms=50",
                        "--runweave.worker.poll-initial-delay-ms=0",
                        "--runweave.worker.heartbeat-initial-delay-ms=600000",
                        "--runweave.scheduler.initial-delay-ms=600000"
                )) {
            JobService jobService = ctx.getBean(JobService.class);
            JobRepository jobRepository = ctx.getBean(JobRepository.class);
            UserRepository userRepository = ctx.getBean(UserRepository.class);
            MeterRegistry meterRegistry = ctx.getBean(MeterRegistry.class);
            WorkerWakeupSubscriber subscriber = ctx.getBean(WorkerWakeupSubscriber.class);

            assertThat(subscriber.isListening()).isFalse();

            AuthenticatedUser user = seedUser(userRepository);
            JobDtos.JobResponse job = submitSyncJob(jobService, user, "redis-down-startup-job");

            awaitJobStatus(jobRepository, job.id(), JobStatus.COMPLETED, 5_000L);
            assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                    .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                    .tag("outcome", "failed")
                    .counter()
                    .count()).isGreaterThanOrEqualTo(1.0);
        }
    }

    @Test
    void stoppingRedisMidRunNeverRollsBackJobCreationAndFallbackCompletesJobs() throws Exception {
        try (GenericContainer<?> ephemeralRedis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379)) {
            ephemeralRedis.start();

            try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(RunWeaveApplication.class)
                    .profiles("all")
                    .web(WebApplicationType.NONE)
                    .run(
                            "--spring.datasource.url=" + postgres.getJdbcUrl(),
                            "--spring.datasource.username=" + postgres.getUsername(),
                            "--spring.datasource.password=" + postgres.getPassword(),
                            "--spring.data.redis.host=" + ephemeralRedis.getHost(),
                            "--spring.data.redis.port=" + ephemeralRedis.getMappedPort(6379),
                            "--spring.data.redis.timeout=200ms",
                            "--runweave.jwt.secret=0123456789abcdef0123456789abcdef",
                            "--runweave.worker.wakeup-enabled=true",
                            "--runweave.worker.poll-interval-ms=50",
                            "--runweave.worker.poll-initial-delay-ms=0",
                            "--runweave.worker.heartbeat-initial-delay-ms=600000",
                            "--runweave.scheduler.initial-delay-ms=600000"
                    )) {
                JobService jobService = ctx.getBean(JobService.class);
                JobRepository jobRepository = ctx.getBean(JobRepository.class);
                UserRepository userRepository = ctx.getBean(UserRepository.class);
                MeterRegistry meterRegistry = ctx.getBean(MeterRegistry.class);
                WorkerWakeupSubscriber subscriber = ctx.getBean(WorkerWakeupSubscriber.class);

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!subscriber.isListening() && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                assertThat(subscriber.isListening()).isTrue();

                AuthenticatedUser user = seedUser(userRepository);
                JobDtos.JobResponse healthyJob = submitSyncJob(jobService, user, "before-redis-stop");
                awaitJobStatus(jobRepository, healthyJob.id(), JobStatus.COMPLETED, 5_000L);

                // Simulate abrupt Redis outage during live execution
                ephemeralRedis.stop();

                JobDtos.JobResponse outageJob1 = submitSyncJob(jobService, user, "during-redis-outage-1");
                JobDtos.JobResponse outageJob2 = submitSyncJob(jobService, user, "during-redis-outage-2");

                awaitJobStatus(jobRepository, outageJob1.id(), JobStatus.COMPLETED, 5_000L);
                awaitJobStatus(jobRepository, outageJob2.id(), JobStatus.COMPLETED, 5_000L);
                assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                        .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                        .tag("outcome", "failed")
                        .counter()
                        .count()).isGreaterThanOrEqualTo(1.0);
            }
        }
    }

    private static AuthenticatedUser seedUser(UserRepository userRepository) {
        User u = new User();
        u.setEmail("resilience-" + UUID.randomUUID() + "@runweave.io");
        u.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        u.setFullName("Resilience Tester");
        u.setRole(Role.USER);
        User saved = userRepository.save(u);
        return new AuthenticatedUser(saved.getId(), saved.getEmail(), Role.USER);
    }

    private static JobDtos.JobResponse submitSyncJob(JobService jobService, AuthenticatedUser user, String name) {
        return jobService.createJob(
                user,
                new JobDtos.CreateJobRequest(
                        name,
                        JobType.DATA_SYNC,
                        JobPriority.NORMAL,
                        ScheduleType.IMMEDIATE,
                        null,
                        1,
                        500L,
                        2.0,
                        30_000L,
                        Map.of("source", "s", "destination", "d", "recordCount", 5, "batchSize", 5)
                ),
                null
        ).job();
    }

    private static void awaitJobStatus(JobRepository jobRepository, UUID jobId, JobStatus expected, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            Job job = jobRepository.findById(jobId).orElseThrow();
            if (job.getStatus() == expected) {
                return;
            }
            Thread.onSpinWait();
        }
        assertThat(jobRepository.findById(jobId).orElseThrow().getStatus()).isEqualTo(expected);
    }

    private static int findUnusedLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
