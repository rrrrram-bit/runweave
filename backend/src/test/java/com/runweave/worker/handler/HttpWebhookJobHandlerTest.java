package com.runweave.worker.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.domain.JobType;
import com.runweave.common.security.DnsResolutionException;
import com.runweave.common.security.DnsResolverGateway;
import com.runweave.common.security.IanaSpecialPurposeRegistry;
import com.runweave.common.security.SsrfBlockedException;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.common.security.WebhookTargetValidator;
import com.runweave.worker.JobLogService;
import com.runweave.worker.handler.webhook.BoundedJsonRequestSerializer;
import com.runweave.worker.handler.webhook.TestWebhookClientSupport;
import com.runweave.worker.handler.webhook.WebhookPayloadParser;
import com.runweave.worker.handler.webhook.WebhookResponseReader;
import com.runweave.worker.handler.webhook.WebhookTransportClient;
import com.runweave.worker.handler.webhook.WebhookTransportExecutor;
import com.runweave.worker.handler.webhook.WebhookTransportOptions;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HttpWebhookJobHandlerTest {

    private HttpServer server;
    private ExecutorService serverExecutor;
    private int serverPort;
    private WebhookTransportExecutor transportExecutor;
    private JobLogService jobLogService;
    private WebhookTargetValidator targetValidator;
    private HttpWebhookJobHandler handler;

    private final AtomicInteger requestCount = new AtomicInteger();
    private final AtomicReference<String> capturedMethod = new AtomicReference<>();
    private final AtomicReference<String> capturedPath = new AtomicReference<>();
    private final AtomicReference<Headers> capturedHeaders = new AtomicReference<>();
    private final AtomicReference<String> capturedBody = new AtomicReference<>();

    @BeforeEach
    void setUp() throws Exception {
        requestCount.set(0);
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        serverExecutor = Executors.newCachedThreadPool();
        server.setExecutor(serverExecutor);
        serverPort = server.getAddress().getPort();
        server.start();

        WebhookTransportOptions options = new WebhookTransportOptions(
                2_000,
                1_000,
                2_000,
                10_000,
                WebhookTransportOptions.DEFAULT_MAX_REQUEST_BODY_BYTES,
                WebhookTransportOptions.DEFAULT_MAX_RESPONSE_BODY_BYTES,
                WebhookTransportOptions.DEFAULT_MAX_RESPONSE_HEADER_BYTES,
                WebhookTransportOptions.DEFAULT_MAX_REQUEST_HEADER_COUNT,
                WebhookTransportOptions.DEFAULT_MAX_REQUEST_HEADER_NAME_LENGTH,
                WebhookTransportOptions.DEFAULT_MAX_REQUEST_HEADER_VALUE_LENGTH,
                WebhookTransportOptions.DEFAULT_MAX_TOTAL_REQUEST_HEADER_BYTES
        );
        transportExecutor = new WebhookTransportExecutor(8);
        WebhookTransportClient transportClient = new WebhookTransportClient(
                TestWebhookClientSupport.forLocalPort(options, serverPort),
                new WebhookResponseReader(options),
                transportExecutor
        );
        WebhookPayloadParser parser = new WebhookPayloadParser(
                new BoundedJsonRequestSerializer(new ObjectMapper()), options);

        jobLogService = mock(JobLogService.class);
        targetValidator = mock(WebhookTargetValidator.class);
        when(targetValidator.validateAndResolve(anyString(), any(Duration.class), any(ExecutionControl.class)))
                .thenAnswer(inv -> {
                    String rawUrl = inv.getArgument(0);
                    URI uri = URI.create(rawUrl);
                    return new ValidatedWebhookTarget(
                            uri,
                            uri.getHost(),
                            uri.getPort() > 0 ? uri.getPort() : 80,
                            List.of(InetAddress.getLoopbackAddress())
                    );
                });

        handler = new HttpWebhookJobHandler(jobLogService, targetValidator, parser, transportClient);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
        if (serverExecutor != null) {
            serverExecutor.shutdownNow();
        }
        if (transportExecutor != null) {
            transportExecutor.close();
        }
    }

    @Test
    void executes2xxWebhookWithRunWeaveHeadersJsonBodyAndRedactedLogs() throws Exception {
        server.createContext("/hooks/order", exchange -> {
            requestCount.incrementAndGet();
            capturedMethod.set(exchange.getRequestMethod());
            capturedPath.set(exchange.getRequestURI().toString());
            capturedHeaders.set(exchange.getRequestHeaders());
            capturedBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] resp = "{\"accepted\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.getResponseHeaders().add("X-Request-Id", "req-downstream-1");
            exchange.getResponseHeaders().add("Set-Cookie", "session=secret-cookie");
            exchange.sendResponseHeaders(202, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });

        UUID jobId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        JobExecutionContext ctx = new JobExecutionContext(
                jobId,
                executionId,
                2,
                Map.of(
                        "url", "http://webhook.example.com/hooks/order?apiKey=topsecret123",
                        "method", "POST",
                        "headers", Map.of(
                                "Authorization", "Bearer super-secret-jwt-token",
                                "X-Custom-Tenant", "acme",
                                "x-runweave-job-id", "spoofed-job-id"
                        ),
                        "body", Map.of("orderId", "ORD-900", "amount", 42)
                ),
                ExecutionControl.withTimeout(Duration.ofSeconds(10)),
                7L,
                "client-idem-abc"
        );

        JobExecutionResult result = handler.execute(ctx);

        assertThat(handler.getSupportedType()).isEqualTo(JobType.HTTP_WEBHOOK);
        assertThat(result.success()).isTrue();
        assertThat(requestCount.get()).isEqualTo(1);
        assertThat(capturedMethod.get()).isEqualTo("POST");
        assertThat(capturedBody.get()).contains("\"orderId\":\"ORD-900\"");

        Headers sent = capturedHeaders.get();
        assertThat(sent.getFirst("X-RunWeave-Idempotency-Key")).isEqualTo("client-idem-abc");
        assertThat(sent.getFirst("X-RunWeave-Job-Id")).isEqualTo(jobId.toString());
        assertThat(sent.getFirst("X-RunWeave-Execution-Id")).isEqualTo(executionId.toString());
        assertThat(sent.getFirst("X-RunWeave-Lease-Epoch")).isEqualTo("7");
        assertThat(sent.getFirst("Authorization")).isEqualTo("Bearer super-secret-jwt-token");
        assertThat(sent.getFirst("X-Custom-Tenant")).isEqualTo("acme");

        assertThat(result.resultSummary())
                .containsEntry("statusCode", 202)
                .containsEntry("method", "POST")
                .containsEntry("host", "webhook.example.com");
        @SuppressWarnings("unchecked")
        Map<String, String> respHeaders = (Map<String, String>) result.resultSummary().get("responseHeaders");
        assertThat(respHeaders).containsEntry("x-request-id", "req-downstream-1");
        assertThat(respHeaders).doesNotContainKey("set-cookie");

        ArgumentCaptor<Map<String, Object>> logMetaCaptor = ArgumentCaptor.forClass(Map.class);
        ArgumentCaptor<String> logMsgCaptor = ArgumentCaptor.forClass(String.class);
        verify(jobLogService, atLeastOnce()).infoBestEffort(any(), logMsgCaptor.capture(), logMetaCaptor.capture());
        assertThat(logMsgCaptor.getAllValues()).noneMatch(msg -> msg.contains("topsecret123") || msg.contains("super-secret-jwt-token"));
        assertThat(logMetaCaptor.getAllValues().toString()).doesNotContain("super-secret-jwt-token");
        assertThat(logMetaCaptor.getAllValues().toString()).doesNotContain("topsecret123");
    }

    @Test
    void fallsBackToDeterministicJobIdempotencyHeaderWhenKeyMissing() throws Exception {
        server.createContext("/hooks/default-idem", exchange -> {
            capturedHeaders.set(exchange.getRequestHeaders());
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });

        UUID jobId = UUID.randomUUID();
        JobExecutionContext ctx = new JobExecutionContext(
                jobId,
                UUID.randomUUID(),
                1,
                Map.of("url", "http://webhook.example.com/hooks/default-idem"),
                ExecutionControl.unbounded(),
                1L,
                null
        );

        JobExecutionResult result = handler.execute(ctx);
        assertThat(result.success()).isTrue();
        assertThat(capturedHeaders.get().getFirst("X-RunWeave-Idempotency-Key")).isEqualTo("job:" + jobId);
    }

    @Test
    void treats429And5xxAsRetryableAndPermanent4xxAsNonRetryable() throws Exception {
        AtomicInteger nextStatus = new AtomicInteger(429);
        server.createContext("/hooks/status", exchange -> {
            exchange.sendResponseHeaders(nextStatus.get(), -1);
            exchange.close();
        });

        JobExecutionContext ctx429 = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1,
                Map.of("url", "http://webhook.example.com/hooks/status"));
        JobExecutionResult r429 = handler.execute(ctx429);
        assertThat(r429.success()).isFalse();
        assertThat(r429.retryable()).isTrue();
        assertThat(r429.errorMessage()).contains("429");

        nextStatus.set(503);
        JobExecutionResult r503 = handler.execute(ctx429);
        assertThat(r503.success()).isFalse();
        assertThat(r503.retryable()).isTrue();
        assertThat(r503.errorMessage()).contains("503");

        nextStatus.set(400);
        JobExecutionResult r400 = handler.execute(ctx429);
        assertThat(r400.success()).isFalse();
        assertThat(r400.retryable()).isFalse();
        assertThat(r400.errorMessage()).contains("400");
    }

    @Test
    void enforcesRealSsrfValidationAtExecutionTimeAndDistinguishesRetryableDnsFailure() throws Exception {
        DnsResolverGateway dnsGateway = mock(DnsResolverGateway.class);
        when(dnsGateway.resolveAll(anyString(), any(), any())).thenAnswer(inv -> {
            String host = inv.getArgument(0);
            if ("internal.example.com".equals(host)) {
                return List.of(InetAddress.getByName("10.0.0.15"));
            }
            if ("flaky-dns.example.com".equals(host)) {
                throw new DnsResolutionException(
                        DnsResolutionException.FailureReason.TIMEOUT, "DNS timed out for " + host);
            }
            throw new IOException("unexpected");
        });

        WebhookTargetValidator realValidator = new WebhookTargetValidator(
                new IanaSpecialPurposeRegistry(), dnsGateway);
        WebhookTransportOptions defaults = WebhookTransportOptions.defaults();
        HttpWebhookJobHandler realSsrfHandler = new HttpWebhookJobHandler(
                jobLogService,
                realValidator,
                new WebhookPayloadParser(new BoundedJsonRequestSerializer(new ObjectMapper()), defaults),
                new WebhookTransportClient(
                        TestWebhookClientSupport.forLocalPort(defaults, serverPort),
                        new WebhookResponseReader(defaults),
                        transportExecutor)
        );

        JobExecutionResult loopbackResult = realSsrfHandler.execute(new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("url", "http://127.0.0.1/admin")));
        assertThat(loopbackResult.success()).isFalse();
        assertThat(loopbackResult.retryable()).isFalse();

        JobExecutionResult privateIpResult = realSsrfHandler.execute(new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("url", "http://internal.example.com/hook")));
        assertThat(privateIpResult.success()).isFalse();
        assertThat(privateIpResult.retryable()).isFalse();

        JobExecutionResult flakyDnsResult = realSsrfHandler.execute(new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("url", "https://flaky-dns.example.com/hook")));
        assertThat(flakyDnsResult.success()).isFalse();
        assertThat(flakyDnsResult.retryable()).isTrue();
    }

    @Test
    void handlesTimeoutsCancellationAndInvalidPayloadsCleanly() throws Exception {
        CountDownLatch timeoutRelease = new CountDownLatch(1);
        CountDownLatch cancelRequestArrived = new CountDownLatch(1);
        CountDownLatch cancelRelease = new CountDownLatch(1);
        server.createContext("/hooks/timeout", exchange -> {
            try {
                timeoutRelease.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.createContext("/hooks/cancel", exchange -> {
            cancelRequestArrived.countDown();
            try {
                cancelRelease.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });

        try {
            // 1. HTTP timeout -> retryable timeout failure
            JobExecutionResult timeoutResult = handler.execute(new JobExecutionContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    1,
                    Map.of("url", "http://webhook.example.com/hooks/timeout", "timeoutMs", 1000)
            ));
            assertThat(timeoutResult.success()).isFalse();
            assertThat(timeoutResult.retryable()).isTrue();
            assertThat(timeoutResult.errorMessage()).containsIgnoringCase("timed out");

            // 2. ExecutionControl cancellation while in flight
            ExecutionControl control = ExecutionControl.withTimeout(Duration.ofSeconds(10));
            CountDownLatch cancelDone = new CountDownLatch(1);
            Thread cancelThread = new Thread(() -> {
                try {
                    if (cancelRequestArrived.await(3, TimeUnit.SECONDS)) {
                        control.cancel(CancellationReason.LEASE_LOST);
                    }
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    cancelDone.countDown();
                }
            });
            cancelThread.start();
            JobExecutionResult cancelResult = handler.execute(new JobExecutionContext(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    1,
                    Map.of("url", "http://webhook.example.com/hooks/cancel"),
                    control
            ));
            assertThat(cancelDone.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(cancelResult.success()).isFalse();
            assertThat(control.isCancelled()).isTrue();

            // 3. Invalid payloads throw InvalidJobPayloadException
            assertThatThrownBy(() -> handler.execute(new JobExecutionContext(
                    UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("method", "POST"))))
                    .isInstanceOf(InvalidJobPayloadException.class);
            assertThatThrownBy(() -> handler.execute(new JobExecutionContext(
                    UUID.randomUUID(), UUID.randomUUID(), 1,
                    Map.of("url", "http://webhook.example.com/hooks/cancel", "method", "GET", "body", "x"))))
                    .isInstanceOf(InvalidJobPayloadException.class);
            assertThatThrownBy(() -> handler.execute(new JobExecutionContext(
                    UUID.randomUUID(), UUID.randomUUID(), 1,
                    Map.of("url", "http://webhook.example.com/hooks/cancel",
                            "headers", Map.of("Content-Type", "text/plain; charset=no-such-charset-999"),
                            "body", "x"))))
                    .isInstanceOf(InvalidJobPayloadException.class)
                    .hasMessageContaining("Content-Type");
        } finally {
            timeoutRelease.countDown();
            cancelRelease.countDown();
        }
    }

    @Test
    void rejectsSpoofedSsrfExceptionMessageSecretExposure() throws Exception {
        when(targetValidator.validateAndResolve(anyString(), any(), any()))
                .thenThrow(new SsrfBlockedException("Blocked target http://169.254.169.254/?token=abc123xyz"));

        JobExecutionResult result = handler.execute(new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), 1, Map.of("url", "http://169.254.169.254/?token=abc123xyz")));
        assertThat(result.success()).isFalse();
        assertThat(result.retryable()).isFalse();
        assertThat(result.errorMessage()).doesNotContain("abc123xyz");
    }
}
