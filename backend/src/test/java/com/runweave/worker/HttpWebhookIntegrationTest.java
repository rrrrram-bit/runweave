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
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.common.security.WebhookTargetValidator;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.Job;
import com.runweave.job.JobExecution;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLogRepository;
import com.runweave.job.JobRepository;
import com.runweave.worker.handler.ExecutionControl;
import com.runweave.worker.handler.JobHandlerRegistry;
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
import org.springframework.data.domain.PageRequest;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class HttpWebhookIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private static HttpServer localServer;
    private static int localPort;
    private static final AtomicInteger responseStatus = new AtomicInteger(200);
    private static final AtomicReference<Headers> lastHeaders = new AtomicReference<>();
    private static final AtomicReference<String> lastBody = new AtomicReference<>();

    @BeforeAll
    static void startHttpServer() throws Exception {
        localServer = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        localPort = localServer.getAddress().getPort();
        localServer.createContext("/webhook", exchange -> {
            lastHeaders.set(exchange.getRequestHeaders());
            lastBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            int code = responseStatus.get();
            exchange.sendResponseHeaders(code, code == 204 ? -1 : resp.length);
            if (code != 204) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(resp);
                }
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
    static class LocalWebhookTestConfig {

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
                    if (rawUrl != null && rawUrl.startsWith("http://webhook.integration.test/")) {
                        URI uri = URI.create(rawUrl);
                        return new ValidatedWebhookTarget(
                                uri, "webhook.integration.test", 80, List.of(InetAddress.getLoopbackAddress()));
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

    @Autowired private JobHandlerRegistry handlerRegistry;
    @Autowired private JobClaimService jobClaimService;
    @Autowired private JobExecutionRunner jobExecutionRunner;
    @Autowired private JobRepository jobRepository;
    @Autowired private JobExecutionRepository jobExecutionRepository;
    @Autowired private JobLogRepository jobLogRepository;
    @Autowired private DeadLetterJobRepository deadLetterJobRepository;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private UserRepository userRepository;

    private User owner;
    private Worker worker;

    @BeforeEach
    void setUp() {
        deadLetterJobRepository.deleteAll();
        jobLogRepository.deleteAll();
        jobRepository.deleteAll();
        workerRepository.deleteAll();
        userRepository.deleteAll();

        owner = new User();
        owner.setEmail("webhook-owner@runweave.io");
        owner.setPasswordHash("$2a$12$dummyhashdummyhashdummyhashdummyhashdummyhashdummy");
        owner.setFullName("Webhook Owner");
        owner.setRole(Role.USER);
        owner = userRepository.save(owner);

        worker = new Worker();
        worker.setId("webhook-worker-1");
        worker.setHostname("localhost");
        worker.setStatus(WorkerStatus.ACTIVE);
        worker.setMaxConcurrency(5);
        worker.setActiveJobs(0);
        worker = workerRepository.save(worker);
    }

    @Test
    void registrySupportsHttpWebhookAndExecutesFullLifecycleWithHeadersRetryDlqAndSsrfBlock() {
        assertThat(handlerRegistry.supports(JobType.HTTP_WEBHOOK)).isTrue();

        // 1. 2xx Success + X-RunWeave-* headers + redacted logs
        responseStatus.set(200);
        Job okJob = createWebhookJob("idem-webhook-123", Map.of(
                "url", "http://webhook.integration.test/webhook?token=secret-query-val",
                "method", "POST",
                "headers", Map.of("Authorization", "Bearer integration-secret-token"),
                "body", Map.of("event", "invoice.paid")
        ));
        ClaimedJob okClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult okResult = jobExecutionRunner.execute(okClaim);
        assertThat(okResult.outcome()).isEqualTo(FinalizationOutcome.COMPLETED);

        Headers sent = lastHeaders.get();
        assertThat(sent.getFirst("X-RunWeave-Idempotency-Key")).isEqualTo("idem-webhook-123");
        assertThat(sent.getFirst("X-RunWeave-Job-Id")).isEqualTo(okJob.getId().toString());
        assertThat(sent.getFirst("X-RunWeave-Execution-Id")).isEqualTo(okClaim.executionId().toString());
        assertThat(sent.getFirst("X-RunWeave-Lease-Epoch")).isEqualTo("1");
        assertThat(lastBody.get()).contains("\"invoice.paid\"");

        JobExecution okExec = jobExecutionRepository.findById(okClaim.executionId()).orElseThrow();
        assertThat(okExec.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
        assertThat(okExec.getResultSummary()).containsEntry("statusCode", 200);

        String logsText = jobLogRepository.findByExecutionIdAndIdGreaterThanOrderByIdAsc(
                okClaim.executionId(), 0L, PageRequest.of(0, 50)).toString();
        assertThat(logsText).doesNotContain("integration-secret-token");
        assertThat(logsText).doesNotContain("secret-query-val");

        // 2. 503 -> Retryable failure -> RETRY_SCHEDULED
        responseStatus.set(503);
        Job retryJob = createWebhookJob(null, Map.of(
                "url", "http://webhook.integration.test/webhook",
                "method", "POST",
                "body", Map.of("retry", true)
        ));
        ClaimedJob retryClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult retryResult = jobExecutionRunner.execute(retryClaim);
        assertThat(retryResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_RETRY_SCHEDULED);
        assertThat(jobRepository.findById(retryJob.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.RETRY_SCHEDULED);

        // 3. 404 -> Non-retryable failure -> DEAD_LETTER
        responseStatus.set(404);
        Job permJob = createWebhookJob(null, Map.of(
                "url", "http://webhook.integration.test/webhook",
                "method", "DELETE"
        ));
        ClaimedJob permClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult permResult = jobExecutionRunner.execute(permClaim);
        assertThat(permResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);
        assertThat(deadLetterJobRepository.findByJobIdAndReprocessedAtIsNull(permJob.getId())).isPresent();

        // 4. Real SSRF blocked target -> Non-retryable DEAD_LETTER without HTTP call
        Job ssrfJob = createWebhookJob(null, Map.of(
                "url", "http://169.254.169.254/latest/meta-data",
                "method", "GET"
        ));
        ClaimedJob ssrfClaim = jobClaimService.tryClaimNext(worker.getId()).orElseThrow();
        FinalizationResult ssrfResult = jobExecutionRunner.execute(ssrfClaim);
        assertThat(ssrfResult.outcome()).isEqualTo(FinalizationOutcome.FAILED_DEAD_LETTERED);
        assertThat(deadLetterJobRepository.findByJobIdAndReprocessedAtIsNull(ssrfJob.getId())).isPresent();
    }

    private Job createWebhookJob(String idempotencyKey, Map<String, Object> payload) {
        Job job = new Job();
        job.setCreatedBy(owner.getId());
        job.setName("webhook-" + UUID.randomUUID());
        job.setJobType(JobType.HTTP_WEBHOOK);
        job.setPriority(JobPriority.NORMAL);
        job.setStatus(JobStatus.QUEUED);
        job.setIdempotencyKey(idempotencyKey);
        job.setPayload(payload);
        return jobRepository.save(job);
    }
}
