package com.runweave.worker.handler.webhook;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.worker.handler.ExecutionControl;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookTransportClientTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private static ValidatedWebhookTarget localTarget(String path) throws Exception {
        return new ValidatedWebhookTarget(
                URI.create("http://hooks.example.test" + path),
                "hooks.example.test",
                80,
                List.of(InetAddress.getByName("127.0.0.1"))
        );
    }

    private static WebhookHttpClientFactory localFactory(WebhookTransportOptions options, int port) {
        return new WebhookHttpClientFactory(options, DefaultClientTlsStrategy.createDefault(), host -> port);
    }

    private static RawRequest readRawHttpRequest(Socket socket) throws IOException {
        InputStream in = socket.getInputStream();
        BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.ISO_8859_1));
        String requestLine = reader.readLine();
        List<String> headers = new ArrayList<>();
        int contentLength = 0;
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            headers.add(line);
            if (line.toLowerCase().startsWith("content-length:")) {
                contentLength = Integer.parseInt(line.substring("content-length:".length()).trim());
            }
        }
        StringBuilder body = new StringBuilder();
        for (int i = 0; i < contentLength; i++) {
            int ch = reader.read();
            if (ch == -1) {
                break;
            }
            body.append((char) ch);
        }
        return new RawRequest(requestLine, headers, body.toString());
    }

    private record RawRequest(String requestLine, List<String> headers, String body) {
    }

    @Test
    void enforcesClientHardeningNoRedirectsRetriesProxyCookiesAuthOrCompression() throws Exception {
        AtomicInteger serverHits = new AtomicInteger();
        List<RawRequest> captured = Collections.synchronizedList(new ArrayList<>());

        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(4)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try (Socket socket = server.accept()) {
                        int hit = serverHits.incrementAndGet();
                        captured.add(readRawHttpRequest(socket));
                        OutputStream out = socket.getOutputStream();
                        if (hit == 1) {
                            // Redirect + Set-Cookie: must NOT follow redirect, must NOT store cookie
                            out.write(("HTTP/1.1 302 Found\r\n"
                                    + "Location: /redirected\r\n"
                                    + "Set-Cookie: session=top-secret-cookie\r\n"
                                    + "Content-Length: 0\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                        } else if (hit == 2) {
                            // 401 WWW-Authenticate: must NOT negotiate auth
                            out.write(("HTTP/1.1 401 Unauthorized\r\n"
                                    + "WWW-Authenticate: Basic realm=\"test\"\r\n"
                                    + "Content-Length: 0\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                        } else if (hit == 3) {
                            // Gzipped response: must NOT auto-decompress
                            ByteArrayOutputStream gzOut = new ByteArrayOutputStream();
                            try (GZIPOutputStream gz = new GZIPOutputStream(gzOut)) {
                                gz.write("hello-compressed".getBytes(StandardCharsets.UTF_8));
                            }
                            byte[] gzBytes = gzOut.toByteArray();
                            out.write(("HTTP/1.1 200 OK\r\n"
                                    + "Content-Encoding: gzip\r\n"
                                    + "Content-Length: " + gzBytes.length + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                            out.write(gzBytes);
                        } else {
                            // Close immediately without response -> must NOT retry
                            socket.close();
                        }
                        out.flush();
                    } catch (Exception ignored) {
                        if (server.isClosed()) {
                            break;
                        }
                    }
                }
            }, "test-hardening-server");
            serverThread.setDaemon(true);
            serverThread.start();

            // Set system proxy to a closed port to verify DefaultRoutePlanner(null) ignores system proxy
            String oldProxyHost = System.getProperty("http.proxyHost");
            String oldProxyPort = System.getProperty("http.proxyPort");
            System.setProperty("http.proxyHost", "127.0.0.1");
            System.setProperty("http.proxyPort", "1");
            try {
                WebhookTransportOptions options = WebhookTransportOptions.defaults();
                WebhookPayloadParser parser = new WebhookPayloadParser(
                        new BoundedJsonRequestSerializer(objectMapper), options);
                WebhookTransportClient client = new WebhookTransportClient(
                        localFactory(options, port), new WebhookResponseReader(options), executor);

                WebhookRequestSpec spec = parser.parse(localTarget("/hook"), Map.of("method", "GET"));

                // 1. Redirect not followed
                WebhookTransportResponse r1 = client.execute(spec, ExecutionControl.unbounded());
                assertThat(r1.statusCode()).isEqualTo(302);
                assertThat(r1.headers()).doesNotContainKey("set-cookie");
                assertThat(serverHits.get()).isEqualTo(1);

                // 2. Cookie not sent, 401 not retried/negotiated
                WebhookTransportResponse r2 = client.execute(spec, ExecutionControl.unbounded());
                assertThat(r2.statusCode()).isEqualTo(401);
                assertThat(serverHits.get()).isEqualTo(2);
                assertThat(captured.get(1).headers())
                        .noneMatch(h -> h.toLowerCase().startsWith("cookie:"))
                        .noneMatch(h -> h.toLowerCase().startsWith("accept-encoding:"));
                assertThat(captured.get(0).requestLine()).endsWith("HTTP/1.1");

                // 3. Compression disabled (bytesRead == raw gzipped length)
                WebhookTransportResponse r3 = client.execute(spec, ExecutionControl.unbounded());
                assertThat(r3.statusCode()).isEqualTo(200);
                assertThat(r3.bytesRead()).isGreaterThan("hello-compressed".length());

                // 4. Connection reset not retried
                assertThatThrownBy(() -> client.execute(spec, ExecutionControl.unbounded()))
                        .isInstanceOf(WebhookTransportException.class);
                assertThat(serverHits.get()).isEqualTo(4);
            } finally {
                if (oldProxyHost == null) {
                    System.clearProperty("http.proxyHost");
                } else {
                    System.setProperty("http.proxyHost", oldProxyHost);
                }
                if (oldProxyPort == null) {
                    System.clearProperty("http.proxyPort");
                } else {
                    System.setProperty("http.proxyPort", oldProxyPort);
                }
            }
        }
    }

    @Test
    void enforcesParserLimitsAndResponseBodyHeaderBoundsAndExactRequestBytes() throws Exception {
        AtomicInteger scenario = new AtomicInteger(1);
        AtomicReference<RawRequest> lastRequest = new AtomicReference<>();

        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(4)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try (Socket socket = server.accept()) {
                        lastRequest.set(readRawHttpRequest(socket));
                        OutputStream out = socket.getOutputStream();
                        int s = scenario.get();
                        if (s == 1) {
                            // Exact 65536 body + allowlisted/disallowed headers
                            byte[] body64k = "a".repeat(65_536).getBytes(StandardCharsets.US_ASCII);
                            out.write(("HTTP/1.1 200 OK\r\n"
                                    + "Content-Type: application/json\r\n"
                                    + "X-Request-Id: req-123\r\n"
                                    + "Retry-After: 5\r\n"
                                    + "Date: Wed, 09 Dec 2026 00:00:00 GMT\r\n"
                                    + "X-Secret-Token: do-not-keep\r\n"
                                    + "Content-Length: 65536\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                            out.write(body64k);
                        } else if (s == 2) {
                            // 65537 bytes -> overflow aborted
                            byte[] bodyOver = "b".repeat(65_537).getBytes(StandardCharsets.US_ASCII);
                            out.write(("HTTP/1.1 200 OK\r\nContent-Length: 65537\r\n\r\n")
                                    .getBytes(StandardCharsets.US_ASCII));
                            out.write(bodyOver);
                        } else if (s == 3) {
                            // > 64 response headers
                            StringBuilder sb = new StringBuilder("HTTP/1.1 200 OK\r\n");
                            for (int i = 0; i < 65; i++) {
                                sb.append("X-H-").append(i).append(": v\r\n");
                            }
                            sb.append("Content-Length: 0\r\n\r\n");
                            out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
                        } else if (s == 4) {
                            // Header line > 8192 bytes
                            String bigLine = "X-Big: " + "x".repeat(8200) + "\r\n";
                            out.write(("HTTP/1.1 200 OK\r\n" + bigLine + "Content-Length: 0\r\n\r\n")
                                    .getBytes(StandardCharsets.US_ASCII));
                        } else if (s == 5) {
                            // > 10 empty lines before status line
                            out.write(("\r\n".repeat(12) + "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                                    .getBytes(StandardCharsets.US_ASCII));
                        } else if (s == 6) {
                            // Aggregate headers > 16384 bytes (within 64 headers and 8192/line)
                            StringBuilder sb = new StringBuilder("HTTP/1.1 200 OK\r\n");
                            String val = "z".repeat(4096);
                            for (int i = 0; i < 5; i++) {
                                sb.append("X-Agg-").append(i).append(": ").append(val).append("\r\n");
                            }
                            sb.append("Content-Length: 0\r\n\r\n");
                            out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
                        }
                        out.flush();
                    } catch (Exception ignored) {
                        if (server.isClosed()) {
                            break;
                        }
                    }
                }
            }, "test-limits-server");
            serverThread.setDaemon(true);
            serverThread.start();

            WebhookTransportOptions options = WebhookTransportOptions.defaults();
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(objectMapper), options);
            WebhookTransportClient client = new WebhookTransportClient(
                    localFactory(options, port), new WebhookResponseReader(options), executor);

            WebhookRequestSpec postSpec = parser.parse(localTarget("/events"), Map.of(
                    "headers", Map.of("Authorization", "Bearer top-secret-token"),
                    "body", Map.of("event", "done", "secret", "top-secret-body")
            ));

            // 1. Exact 65536 body + safe headers + exact request bytes
            scenario.set(1);
            WebhookTransportResponse ok = client.execute(postSpec, ExecutionControl.unbounded());
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(ok.bytesRead()).isEqualTo(65_536L);
            assertThat(ok.bodyOverflow()).isFalse();
            assertThat(ok.headers()).containsOnlyKeys(
                    "content-type", "content-length", "x-request-id", "retry-after", "date");
            assertThat(lastRequest.get().body()).isEqualTo(new String(postSpec.body(), StandardCharsets.UTF_8));

            // 2. 65537 body -> overflow
            scenario.set(2);
            WebhookTransportResponse overflow = client.execute(postSpec, ExecutionControl.unbounded());
            assertThat(overflow.bodyOverflow()).isTrue();
            assertThat(overflow.bytesRead()).isEqualTo(65_537L);

            // 3..6 Parser & aggregate header limits reject without leaking secrets
            for (int sc : List.of(3, 4, 5, 6)) {
                scenario.set(sc);
                assertThatThrownBy(() -> client.execute(postSpec, ExecutionControl.unbounded()))
                        .as("Scenario %d should fail protocol/header validation", sc)
                        .isInstanceOf(WebhookTransportException.class)
                        .satisfies(ex -> {
                            assertThat(((WebhookTransportException) ex).getKind())
                                    .isEqualTo(WebhookTransportException.Kind.PROTOCOL_ERROR);
                            assertThat(ex.getMessage())
                                    .doesNotContain("top-secret-token")
                                    .doesNotContain("top-secret-body");
                        });
            }
        }
    }

    @Test
    void handlesTimeoutsStallsCancellationInterruptionAndExecutorOverloadWithoutLeakingThreads()
            throws Exception {
        AtomicInteger stallMode = new AtomicInteger(1);
        AtomicReference<CountDownLatch> headerStallReceived = new AtomicReference<>(new CountDownLatch(1));

        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(1)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket socket = server.accept();
                        Thread worker = new Thread(() -> {
                            try (socket) {
                                int mode = stallMode.get();
                                if (mode == 1) {
                                    // TLS handshake stall: accept TCP and hold open
                                    Thread.sleep(5_000);
                                } else if (mode == 2) {
                                    // Response header stall
                                    readRawHttpRequest(socket);
                                    headerStallReceived.get().countDown();
                                    Thread.sleep(5_000);
                                } else if (mode == 3) {
                                    // Response body stall
                                    readRawHttpRequest(socket);
                                    OutputStream out = socket.getOutputStream();
                                    out.write("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial"
                                            .getBytes(StandardCharsets.US_ASCII));
                                    out.flush();
                                    Thread.sleep(5_000);
                                }
                            } catch (Exception ignored) {
                                // Expected on client abort
                            }
                        });
                        worker.setDaemon(true);
                        worker.start();
                    } catch (Exception ignored) {
                        if (server.isClosed()) {
                            break;
                        }
                    }
                }
            }, "test-stall-server");
            serverThread.setDaemon(true);
            serverThread.start();

            WebhookTransportOptions fastOptions = new WebhookTransportOptions(
                    300, 300, 1_000, 5_000,
                    262_144, 65_536, 16_384, 32, 128, 4_096, 16_384);
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(objectMapper), fastOptions);
            WebhookTransportClient client = new WebhookTransportClient(
                    localFactory(fastOptions, port), new WebhookResponseReader(fastOptions), executor);

            // 1. TLS handshake stall -> TIMEOUT
            stallMode.set(1);
            ValidatedWebhookTarget tlsStallTarget = new ValidatedWebhookTarget(
                    URI.create("https://hooks.example.test/tls-stall"),
                    "hooks.example.test",
                    443,
                    List.of(InetAddress.getByName("127.0.0.1"))
            );
            assertThatThrownBy(() -> client.execute(
                    parser.parse(tlsStallTarget, Map.of("method", "GET", "timeoutMs", 1_000)),
                    ExecutionControl.unbounded()))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.TIMEOUT));

            // 2. Response header stall -> TIMEOUT (must not cancel ExecutionControl)
            stallMode.set(2);
            ExecutionControl controlForTimeout = ExecutionControl.unbounded();
            assertThatThrownBy(() -> client.execute(
                    parser.parse(localTarget("/hdr-stall"), Map.of("method", "GET", "timeoutMs", 1_000)),
                    controlForTimeout))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.TIMEOUT));
            assertThat(controlForTimeout.isCancelled()).isFalse();

            // 3. Response body stall -> TIMEOUT
            stallMode.set(3);
            assertThatThrownBy(() -> client.execute(
                    parser.parse(localTarget("/body-stall"), Map.of("method", "GET", "timeoutMs", 1_000)),
                    ExecutionControl.unbounded()))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.TIMEOUT));

            // 4. External ExecutionControl.cancel() + shared executor overload rejection
            stallMode.set(2);
            CountDownLatch step4Received = new CountDownLatch(1);
            headerStallReceived.set(step4Received);
            ExecutionControl cancelControl = ExecutionControl.unbounded();
            AtomicReference<Throwable> asyncErr = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);
            Thread caller = new Thread(() -> {
                try {
                    client.execute(
                            parser.parse(localTarget("/cancel"), Map.of("method", "GET", "timeoutMs", 5_000)),
                            cancelControl);
                } catch (Throwable t) {
                    asyncErr.set(t);
                } finally {
                    done.countDown();
                }
            });
            caller.start();
            assertThat(step4Received.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(executor.getActiveCount()).isEqualTo(1);

            // While the single executor slot is busy, a second request must be rejected as OVERLOADED
            assertThatThrownBy(() -> client.execute(
                    parser.parse(localTarget("/overload"), Map.of("method", "GET", "timeoutMs", 5_000)),
                    ExecutionControl.unbounded()))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.OVERLOADED));

            cancelControl.cancel();
            assertThat(done.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(asyncErr.get())
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.CANCELLED));

            // 5. Cancellation before submission
            ExecutionControl preCancelled = ExecutionControl.unbounded();
            preCancelled.cancel();
            assertThatThrownBy(() -> client.execute(
                    parser.parse(localTarget("/pre-cancel"), Map.of("method", "GET")),
                    preCancelled))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.CANCELLED));

            // 6. Handler thread interruption propagates InterruptedException and aborts network
            CountDownLatch step6Received = new CountDownLatch(1);
            headerStallReceived.set(step6Received);
            AtomicBoolean interruptedPropagated = new AtomicBoolean(false);
            CountDownLatch interruptDone = new CountDownLatch(1);
            Thread interruptingCaller = new Thread(() -> {
                try {
                    client.execute(
                            parser.parse(localTarget("/interrupt"), Map.of("method", "GET", "timeoutMs", 5_000)),
                            ExecutionControl.unbounded());
                } catch (InterruptedException ex) {
                    interruptedPropagated.set(true);
                    Thread.currentThread().interrupt();
                } catch (Throwable ignored) {
                    // Should not happen
                } finally {
                    interruptDone.countDown();
                }
            });
            interruptingCaller.start();
            assertThat(step6Received.await(2, TimeUnit.SECONDS)).isTrue();
            interruptingCaller.interrupt();
            assertThat(interruptDone.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(interruptedPropagated.get()).isTrue();

            // 7. Executor shutdown completes cleanly with no leaked threads
            assertThat(executor.shutdownAndAwait(Duration.ofSeconds(2))).isTrue();
            assertThat(executor.getActiveCount()).isZero();
        }
    }

    @Test
    void doesNotDrainRemainingBodyAfterResponseOverflow() throws Exception {
        CountDownLatch releaseServerSocket = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(2)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                try (Socket socket = server.accept()) {
                    socket.getInputStream().read(new byte[512]);
                    var out = socket.getOutputStream();
                    out.write(("HTTP/1.1 200 OK\r\nContent-Length: 100000000\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    byte[] chunk = new byte[70_000];
                    out.write(chunk);
                    out.flush();
                    releaseServerSocket.await(10, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // Closed when client aborts overflow connection
                }
            }, "overflow-stall-server");
            serverThread.setDaemon(true);
            serverThread.start();

            WebhookTransportOptions options = WebhookTransportOptions.defaults();
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(objectMapper), options);
            WebhookTransportClient client = new WebhookTransportClient(
                    localFactory(options, port), new WebhookResponseReader(options), executor);

            long startNanos = System.nanoTime();
            WebhookTransportResponse response = client.execute(
                    parser.parse(localTarget("/overflow"), Map.of("method", "GET", "timeoutMs", 5_000)),
                    ExecutionControl.unbounded());
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

            assertThat(response.bodyOverflow()).isTrue();
            assertThat(response.bytesRead()).isEqualTo(65_537L);
            assertThat(elapsedMs).isLessThan(2_500L);
        } finally {
            releaseServerSocket.countDown();
        }
    }
}
