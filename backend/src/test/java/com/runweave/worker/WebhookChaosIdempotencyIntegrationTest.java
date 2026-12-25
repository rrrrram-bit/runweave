package com.runweave.worker;

import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.ExecutionStatus;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.Role;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.security.DnsResolverGateway;
import com.runweave.common.security.IanaSpecialPurposeRegistry;
import com.runweave.common.security.SsrfValidator;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.common.security.WebhookTargetValidator;
import com.runweave.common.exception.BadRequestException;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLeaseService;
import com.runweave.job.JobRepository;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.webhook.TestWebhookClientSupport;
import com.runweave.worker.handler.webhook.WebhookHttpClientFactory;
import com.runweave.worker.handler.webhook.WebhookTransportOptions;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies stale-worker / lease-expiry duplicate {@code HTTP_WEBHOOK} delivery vs downstream
 * {@code X-RunWeave-Idempotency-Key} deduplication and lease-epoch fencing without weakening
 * production SSRF protections.
 *
 * <p>Note: This in-process integration test models an expired lease where a stale worker still
 * performs HTTP delivery and is subsequently fenced out before Worker 2 retries cleanly; it does
 * not simulate an OS process {@code SIGKILL} crash (which is tested in the isolated Compose chaos harness).</p>
 */
@Testcontainers
@SpringBootTest(properties = {
        "runweave.worker.wakeup-enabled=false",
        "runweave.worker.poll-initial-delay-ms=600000",
        "runweave.worker.heartbeat-initial-delay-ms=600000"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class WebhookChaosIdempotencyIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    record DeliveryRecord(String idempotencyKey, String jobId, String executionId, String leaseEpoch) {}

    private static HttpServer localServer;
    private static int localPort;
    private static final CopyOnWriteArrayList<DeliveryRecord> physicalDeliveries = new CopyOnWriteArrayList<>();
    private static final ConcurrentHashMap<String, String> downstreamSideEffects = new ConcurrentHashMap<>();

    @BeforeAll
    static void startHttpServer() throws Exception {
        localServer = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        localPort = localServer.getAddress().getPort();
        localServer.createContext("/webhook", exchange -> {
            Headers reqHeaders = exchange.getRequestHeaders();
            String idemKey = reqHeaders.getFirst("X-RunWeave-Idempotency-Key");
            String jobId = reqHeaders.getFirst("X-RunWeave-Job-Id");
            String execId = reqHeaders.getFirst("X-RunWeave-Execution-Id");
            String epoch = reqHeaders.getFirst("X-RunWeave-Lease-Epoch");

            physicalDeliveries.add(new DeliveryRecord(idemKey, jobId, execId, epoch));
            if (idemKey != null && !idemKey.isBlank()) {
                downstreamSideEffects.putIfAbsent(idemKey, execId);
            }

            byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
            exchange.close();
        });
        localServer.start();
    }

    @AfterAll
    static void stopHttpServer() {
        if (localServer != null) {
            localServer.stop(0);
        }
    }

    @TestConfiguration
    static class LocalWebhookChaosConfig {

        @Bean
        @Primary
        WebhookHttpClientFactory testWebhookHttpClientFactory(WebhookTransportOptions options) {
            return TestWebhookClientSupport.forLocalPort(options, localPort);
        }

        @Bean
        @Primary
        WebhookTargetValidator testWebhookTargetValidator(
                IanaSpecialPurposeRegistry registry,
                DnsResolverGateway dnsGateway
        ) {
            return new WebhookTargetValidator(registry, dnsGateway) {
                @Override
                public ValidatedWebhookTarget validateAndResolve(
                        String rawUrl, Duration dnsTimeout, ExecutionControl executionControl)
                        throws InterruptedException {
                    if (rawUrl != null && rawUrl.startsWith("http://webhook.chaos.test/")) {
                        URI uri = URI.create(rawUrl);
                        return new ValidatedWebhookTarget(
                                uri, "webhook.chaos.test", 80, List.of(InetAddress.getLoopbackAddress()));
                    }
                    return super.validateAndResolve(rawUrl, dnsTimeout, executionControl);
                }
            };
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionRunner jobExecutionRunner;
    @Autowired private JobExecutionFinalizer finalizer;
    @Autowired private JobLeaseService jobLeaseService;
    @Autowired private SsrfValidator ssrfValidator;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository jobExecutionRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private UserRepository userRepository;
    @Autowired private JdbcTemplate jdbcTemplate;

    private User owner;
    private Worker worker1;
    private Worker worker2;

    @BeforeEach
    void setUp() {
        physicalDeliveries.clear();
        downstreamSideEffects.clear();
        jdbcTemplate.execute("DELETE FROM outbox_events");
        jdbcTemplate.execute("DELETE FROM dead_letter_jobs");
        jdbcTemplate.execute("DELETE FROM job_logs");
        jdbcTemplate.execute("UPDATE jobs SET active_execution_id = NULL");
        jdbcTemplate.execute("DELETE FROM job_executions");
        jdbcTemplate.execute("DELETE FROM jobs");
        jdbcTemplate.execute("DELETE FROM workers");
        jdbcTemplate.execute("DELETE FROM users");

        owner = new User();
        owner.setEmail("webhook-chaos-" + UUID.randomUUID() + "@runweave.io");
        owner.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        owner.setFullName("Webhook Chaos");
        owner.setRole(Role.USER);
        owner = userRepository.save(owner);

        worker1 = saveWorker("chaos-worker-1");
        worker2 = saveWorker("chaos-worker-2");
    }

    private Worker saveWorker(String id) {
        Worker w = new Worker();
        w.setId(id);
        w.setHostname(id);
        w.setStatus(WorkerStatus.ACTIVE);
        w.setMaxConcurrency(10);
        w.setActiveJobs(0);
        return workerRepository.save(w);
    }

    @Test
    void staleWorkerDeliveringAfterLeaseExpiryIsFencedOutWithSingleDownstreamSideEffectViaIdempotencyKey() {
        // Production SSRF rules remain intact for real loopback / metadata targets
        assertThatThrownBy(() -> ssrfValidator.validateAndResolve("http://127.0.0.1/webhook"))
                .isInstanceOf(BadRequestException.class);
        assertThatThrownBy(() -> ssrfValidator.validateAndResolve("http://169.254.169.254/latest/meta-data"))
                .isInstanceOf(BadRequestException.class);

        String idemKey = "chaos-webhook-idem-" + UUID.randomUUID();
        Job job = new Job();
        job.setCreatedBy(owner.getId());
        job.setName("chaos-webhook");
        job.setJobType(JobType.HTTP_WEBHOOK);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setMaxRetries(2);
        job.setIdempotencyKey(idemKey);
        job.setPayload(Map.of(
                "url", "http://webhook.chaos.test/webhook",
                "method", "POST",
                "body", Map.of("event", "order.created")
        ));
        job = jobRepository.save(job);

        // 1. Worker 1 claims attempt 1 (lease_epoch = 1), then stalls until after its PostgreSQL lease expires.
        ClaimedJob claim1 = jobClaimService.tryClaimNext(worker1.getId()).orElseThrow();
        assertThat(claim1.attemptNumber()).isEqualTo(1);
        assertThat(claim1.leaseEpoch()).isEqualTo(1L);

        // Expire attempt 1's lease before Worker 1 delivers/finalizes (models stale-worker duplicate delivery,
        // not an OS process crash), confirming physical delivery occurs and finalization is fenced out.
        jdbcTemplate.update(
                "UPDATE jobs SET lease_expires_at = clock_timestamp() - INTERVAL '5 seconds' WHERE id = ?",
                job.getId());
        FinalizationResult staleAttemptResult = jobExecutionRunner.execute(claim1);
        assertThat(staleAttemptResult.outcome()).isEqualTo(FinalizationOutcome.FENCED_OUT);

        // Reclaim expired attempt 1 lease and promote RETRY_SCHEDULED -> QUEUED for attempt 2
        JobLeaseService.ReclaimResult reclaimed = jobLeaseService.tryReclaimExpiredLease(
                job.getId(), claim1.executionId(), claim1.leaseEpoch());
        assertThat(reclaimed.outcome()).isEqualTo(JobLeaseService.ReclaimOutcome.RECLAIMED_FOR_RETRY);
        jdbcTemplate.update("UPDATE jobs SET status = 'QUEUED', next_run_at = NULL WHERE id = ?", job.getId());

        // 2. Worker 2 claims attempt 2 (lease_epoch = 2) and completes cleanly
        ClaimedJob claim2 = jobClaimService.tryClaimNext(worker2.getId()).orElseThrow();
        assertThat(claim2.attemptNumber()).isEqualTo(2);
        assertThat(claim2.leaseEpoch()).isEqualTo(2L);

        FinalizationResult attempt2Result = jobExecutionRunner.execute(claim2);
        assertThat(attempt2Result.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        // Even if stale Worker 1 later attempts finalization, fencing rejects it
        FinalizationResult fenced = finalizer.finalizeSuccess(claim1, Map.of("stale", true));
        assertThat(fenced.fencedOut()).isTrue();

        // Both attempts delivered physically over HTTP (epochs 1 & 2), while receiver recorded 1 idempotent side effect
        assertThat(physicalDeliveries)
                .hasSize(2)
                .extracting(DeliveryRecord::idempotencyKey, DeliveryRecord::leaseEpoch)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(idemKey, "1"),
                        org.assertj.core.groups.Tuple.tuple(idemKey, "2")
                );
        assertThat(downstreamSideEffects).containsOnlyKeys(idemKey);

        List<JobExecution> executions = jobExecutionRepository.findByJobIdOrderByAttemptNumberDesc(job.getId());
        assertThat(executions).hasSize(2);
        assertThat(executions.stream().filter(e -> e.getStatus() == ExecutionStatus.SUCCEEDED)).hasSize(1);
        assertThat(jobRepository.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.COMPLETED);
    }
}
