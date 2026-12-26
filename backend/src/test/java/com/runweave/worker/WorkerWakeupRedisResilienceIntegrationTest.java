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
import com.runweave.common.redis.RedisKeys;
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
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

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

    /**
     * Verifies mid-run Redis TCP connectivity interruption and automatic Pub/Sub subscriber reconnection
     * via a local {@link RedisTcpProxy} (keeping the Testcontainers Redis mapped port fixed). Actual Redis
     * process stop/start under persistence and AUTH is exercised by the live Compose chaos harness.
     */
    @Test
    void redisConnectivityInterruptionCompletesJobsDuringOutageAndRestoresWakeupSubscriberAfterReconnect()
            throws Exception {
        try (GenericContainer<?> ephemeralRedis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
             RedisTcpProxy proxy = new RedisTcpProxy(ephemeralRedis)) {
            ephemeralRedis.start();
            proxy.start();

            try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(RunWeaveApplication.class)
                    .profiles("all")
                    .web(WebApplicationType.NONE)
                    .run(
                            "--spring.datasource.url=" + postgres.getJdbcUrl(),
                            "--spring.datasource.username=" + postgres.getUsername(),
                            "--spring.datasource.password=" + postgres.getPassword(),
                            "--spring.data.redis.host=127.0.0.1",
                            "--spring.data.redis.port=" + proxy.getPort(),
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
                StringRedisTemplate redisTemplate = ctx.getBean(StringRedisTemplate.class);

                awaitSubscriberActive(ephemeralRedis, subscriber, redisTemplate, 5_000L);
                AuthenticatedUser user = seedUser(userRepository);

                // Simulate mid-run Redis TCP connectivity outage (proxy drop) rather than container restart
                proxy.simulateOutage();
                JobDtos.JobResponse duringOutage = submitSyncJob(jobService, user, "redis-interruption-during-outage");
                awaitJobStatus(jobRepository, duringOutage.id(), JobStatus.COMPLETED, 5_000L);

                // Restore proxy connectivity and wait until Redis reports an active Pub/Sub subscriber
                proxy.restore();
                awaitSubscriberActive(ephemeralRedis, subscriber, redisTemplate, 10_000L);

                double sentBefore = meterRegistry.get("runweave.worker.wakeup.published")
                        .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                        .tag("outcome", "sent")
                        .counter()
                        .count();
                double receivedBefore = meterRegistry.get("runweave.worker.wakeup.received")
                        .counter()
                        .count();

                JobDtos.JobResponse afterRecovery = submitSyncJob(jobService, user, "redis-interruption-after-reconnect");
                awaitJobStatus(jobRepository, afterRecovery.id(), JobStatus.COMPLETED, 5_000L);

                assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                        .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                        .tag("outcome", "sent")
                        .counter()
                        .count()).isGreaterThan(sentBefore);
                awaitCounterGreaterThan(meterRegistry, "runweave.worker.wakeup.received", receivedBefore, 5_000L);
            }
        }
    }

    /**
     * Verifies that if Redis is unreachable when the worker boots (causing initial subscription to fail),
     * fallback polling completes jobs immediately and background recovery automatically subscribes to Pub/Sub
     * once Redis becomes available.
     */
    @Test
    void workerStartsWhileRedisIsUnavailableThenAutomaticallySubscribesWhenRedisBecomesAvailable()
            throws Exception {
        try (GenericContainer<?> ephemeralRedis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
             RedisTcpProxy proxy = new RedisTcpProxy(ephemeralRedis)) {
            ephemeralRedis.start();
            proxy.start();
            // Simulate Redis down at worker startup
            proxy.simulateOutage();

            try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(RunWeaveApplication.class)
                    .profiles("all")
                    .web(WebApplicationType.NONE)
                    .run(
                            "--spring.datasource.url=" + postgres.getJdbcUrl(),
                            "--spring.datasource.username=" + postgres.getUsername(),
                            "--spring.datasource.password=" + postgres.getPassword(),
                            "--spring.data.redis.host=127.0.0.1",
                            "--spring.data.redis.port=" + proxy.getPort(),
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
                StringRedisTemplate redisTemplate = ctx.getBean(StringRedisTemplate.class);

                assertThat(subscriber.isListening()).isFalse();

                AuthenticatedUser user = seedUser(userRepository);
                JobDtos.JobResponse duringStartupOutage = submitSyncJob(jobService, user, "startup-redis-down-job");
                awaitJobStatus(jobRepository, duringStartupOutage.id(), JobStatus.COMPLETED, 5_000L);

                // Bring Redis connectivity online after startup failure; wait until background recovery subscribes
                proxy.restore();
                awaitSubscriberActive(ephemeralRedis, subscriber, redisTemplate, 10_000L);

                double sentBefore = meterRegistry.get("runweave.worker.wakeup.published")
                        .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                        .tag("outcome", "sent")
                        .counter()
                        .count();
                double receivedBefore = meterRegistry.get("runweave.worker.wakeup.received")
                        .counter()
                        .count();

                JobDtos.JobResponse afterStartupRecovery = submitSyncJob(jobService, user, "startup-redis-recovered-job");
                awaitJobStatus(jobRepository, afterStartupRecovery.id(), JobStatus.COMPLETED, 5_000L);

                assertThat(meterRegistry.get("runweave.worker.wakeup.published")
                        .tag("source", WorkerWakeupPublisher.SOURCE_AFTER_COMMIT)
                        .tag("outcome", "sent")
                        .counter()
                        .count()).isGreaterThan(sentBefore);
                awaitCounterGreaterThan(meterRegistry, "runweave.worker.wakeup.received", receivedBefore, 5_000L);
            }
        }
    }

    private static void awaitCounterGreaterThan(
            MeterRegistry meterRegistry, String meterName, double baseline, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (meterRegistry.get(meterName).counter().count() > baseline) {
                return;
            }
            Thread.onSpinWait();
        }
        assertThat(meterRegistry.get(meterName).counter().count()).isGreaterThan(baseline);
    }

    private static void awaitSubscriberActive(
            GenericContainer<?> redisContainer,
            WorkerWakeupSubscriber subscriber,
            StringRedisTemplate redisTemplate,
            long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        long maxAttemptNanos = TimeUnit.SECONDS.toNanos(2);
        long lastSubscriberCount = -1L;
        boolean lastPingOk = false;
        AtomicBoolean probeTimedOut = new AtomicBoolean(false);

        ExecutorService probeExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread t = new Thread(runnable, "redis-pubsub-probe");
            t.setDaemon(true);
            return t;
        });
        try {
            while (true) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Interrupted while waiting for Redis wakeup subscriber");
                }
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                if (subscriber.isListening()) {
                    try {
                        lastPingOk = "PONG".equals(redisTemplate.execute((RedisCallback<String>) RedisConnection::ping));
                    } catch (RuntimeException ignored) {
                        lastPingOk = false;
                    }
                    if (lastPingOk && !probeTimedOut.get()) {
                        remainingNanos = deadline - System.nanoTime();
                        if (remainingNanos <= 0L) {
                            break;
                        }
                        long attemptNanos = Math.min(maxAttemptNanos, remainingNanos);
                        long observedCount = queryWakeupChannelSubscribersBounded(
                                redisContainer, probeExecutor, attemptNanos, probeTimedOut);
                        if (!probeTimedOut.get()) {
                            lastSubscriberCount = observedCount;
                            if (lastSubscriberCount >= 1L) {
                                return;
                            }
                        }
                    }
                }
                remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                LockSupport.parkNanos(Math.min(TimeUnit.MILLISECONDS.toNanos(25), remainingNanos));
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Interrupted while waiting for Redis wakeup subscriber");
                }
            }
        } finally {
            probeExecutor.shutdownNow();
        }

        boolean listening = subscriber.isListening();
        assertThat(listening)
                .as("WorkerWakeupSubscriber listening state after %d ms (listening=%s, pingOk=%s, pubsubNumsub=%d, probeTimedOut=%s)",
                        timeoutMs, listening, lastPingOk, lastSubscriberCount, probeTimedOut.get())
                .isTrue();
        assertThat(lastPingOk)
                .as("Redis PING state after %d ms (listening=%s, pingOk=%s, pubsubNumsub=%d, probeTimedOut=%s)",
                        timeoutMs, listening, lastPingOk, lastSubscriberCount, probeTimedOut.get())
                .isTrue();
        assertThat(lastSubscriberCount)
                .as("Redis PUBSUB NUMSUB %s count after %d ms (listening=%s, pingOk=%s, pubsubNumsub=%d, probeTimedOut=%s)",
                        RedisKeys.WORKER_WAKEUP_CHANNEL, timeoutMs, listening, lastPingOk, lastSubscriberCount, probeTimedOut.get())
                .isGreaterThanOrEqualTo(1L);
    }

    private static long queryWakeupChannelSubscribersBounded(
            GenericContainer<?> redisContainer,
            ExecutorService probeExecutor,
            long timeoutNanos,
            AtomicBoolean probeTimedOut) throws InterruptedException {
        if (probeTimedOut.get() || probeExecutor.isShutdown()) {
            return -1L;
        }
        int cliTimeoutSeconds = (int) Math.max(1L, (timeoutNanos + 999_999_999L) / 1_000_000_000L);
        Future<Long> future = probeExecutor.submit(() -> {
            var result = redisContainer.execInContainer(
                    "timeout", String.valueOf(cliTimeoutSeconds),
                    "redis-cli", "--raw", "PUBSUB", "NUMSUB", RedisKeys.WORKER_WAKEUP_CHANNEL);
            if (result.getExitCode() != 0) {
                return -1L;
            }
            return parseWakeupChannelSubscribers(result.getStdout());
        });
        try {
            return future.get(timeoutNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException ex) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw ex;
        } catch (TimeoutException ex) {
            probeTimedOut.set(true);
            future.cancel(true);
            probeExecutor.shutdownNow();
            return -1L;
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw interrupted;
            }
            // Transient IO / exec failures are treated as not-ready until the deadline expires
            return -1L;
        }
    }

    private static long parseWakeupChannelSubscribers(String stdout) {
        if (stdout == null || stdout.isBlank()) {
            return -1L;
        }
        String[] lines = stdout.strip().split("\\R+");
        if (lines.length < 2 || lines.length % 2 != 0) {
            return -1L;
        }
        for (int i = 0; i < lines.length; i += 2) {
            if (RedisKeys.WORKER_WAKEUP_CHANNEL.equals(lines[i].trim())) {
                try {
                    return Long.parseLong(lines[i + 1].trim());
                } catch (NumberFormatException ex) {
                    return -1L;
                }
            }
        }
        return -1L;
    }

    /** Local TCP proxy for deterministic Redis connectivity interruption without container port rebinding. */
    private static final class RedisTcpProxy implements AutoCloseable {
        private final GenericContainer<?> target;
        private final AtomicBoolean accepting = new AtomicBoolean(true);
        private final List<Socket> activeSockets = new CopyOnWriteArrayList<>();
        private ServerSocket serverSocket;
        private Thread acceptThread;

        private RedisTcpProxy(GenericContainer<?> target) {
            this.target = target;
        }

        void start() throws IOException {
            serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            acceptThread = new Thread(this::acceptLoop, "redis-test-proxy");
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        int getPort() {
            return serverSocket.getLocalPort();
        }

        void simulateOutage() {
            accepting.set(false);
            closeActiveSockets();
        }

        void restore() {
            accepting.set(true);
        }

        private void acceptLoop() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket client = serverSocket.accept();
                    if (!accepting.get()) {
                        client.close();
                        continue;
                    }
                    Socket upstream = new Socket(target.getHost(), target.getMappedPort(6379));
                    activeSockets.add(client);
                    activeSockets.add(upstream);
                    forwardAsync(client, upstream);
                    forwardAsync(upstream, client);
                } catch (IOException ignored) {
                    if (serverSocket.isClosed()) {
                        return;
                    }
                }
            }
        }

        private void forwardAsync(Socket src, Socket dst) {
            Thread t = new Thread(() -> {
                try (InputStream in = src.getInputStream(); OutputStream out = dst.getOutputStream()) {
                    byte[] buf = new byte[4096];
                    int read;
                    while ((read = in.read(buf)) != -1) {
                        out.write(buf, 0, read);
                        out.flush();
                    }
                } catch (IOException ignored) {
                    // Connection dropped on outage/close
                } finally {
                    closeQuietly(src);
                    closeQuietly(dst);
                }
            }, "redis-proxy-fwd");
            t.setDaemon(true);
            t.start();
        }

        private void closeActiveSockets() {
            for (Socket s : activeSockets) {
                closeQuietly(s);
            }
            activeSockets.clear();
        }

        private static void closeQuietly(Socket s) {
            try {
                s.close();
            } catch (IOException ignored) {
                // Best-effort close
            }
        }

        @Override
        public void close() throws IOException {
            accepting.set(false);
            closeActiveSockets();
            if (serverSocket != null) {
                serverSocket.close();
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
