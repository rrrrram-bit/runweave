package com.runweave.worker.handler.webhook;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.worker.handler.ExecutionControl;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookTransportCancellationRaceTest {

    private enum RacePoint {
        BEFORE_CLIENT_PUBLISH,
        AFTER_CLIENT_PUBLISH,
        BEFORE_REQUEST_PUBLISH,
        AFTER_REQUEST_PUBLISH,
        BEFORE_FUTURE_PUBLISH,
        AFTER_FUTURE_PUBLISH
    }

    private static ValidatedWebhookTarget localTarget(String path) throws Exception {
        return new ValidatedWebhookTarget(
                URI.create("http://hooks.example.test" + path),
                "hooks.example.test",
                80,
                List.of(InetAddress.getByName("127.0.0.1"))
        );
    }

    @Test
    void handlesAllPreAndPostPublicationCancellationRacesDeterministicallyWithoutSendingOrLeaking()
            throws Exception {
        AtomicInteger serverHits = new AtomicInteger();

        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(4)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try (Socket socket = server.accept()) {
                        serverHits.incrementAndGet();
                        BufferedReader reader = new BufferedReader(
                                new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                        String line;
                        while ((line = reader.readLine()) != null && !line.isEmpty()) {
                            // drain
                        }
                        OutputStream out = socket.getOutputStream();
                        out.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
                        out.flush();
                    } catch (Exception ignored) {
                        if (server.isClosed()) {
                            break;
                        }
                    }
                }
            }, "test-race-server");
            serverThread.setDaemon(true);
            serverThread.start();

            WebhookTransportOptions options = WebhookTransportOptions.defaults();
            WebhookHttpClientFactory factory = new WebhookHttpClientFactory(
                    options, DefaultClientTlsStrategy.createDefault(), host -> port);
            WebhookResponseReader reader = new WebhookResponseReader(options);
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(new ObjectMapper()), options);
            WebhookRequestSpec spec = parser.parse(localTarget("/race"), Map.of("method", "GET"));

            for (RacePoint point : RacePoint.values()) {
                int hitsBefore = serverHits.get();
                CountDownLatch reached = new CountDownLatch(1);
                CountDownLatch cancelled = new CountDownLatch(1);
                ExecutionControl control = ExecutionControl.unbounded();

                WebhookTransportClient.LifecycleProbe probe = new WebhookTransportClient.LifecycleProbe() {
                    private void pauseIf(RacePoint target) {
                        if (point == target) {
                            reached.countDown();
                            try {
                                assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }

                    @Override
                    public void beforeClientPublish() {
                        pauseIf(RacePoint.BEFORE_CLIENT_PUBLISH);
                    }

                    @Override
                    public void afterClientPublish() {
                        pauseIf(RacePoint.AFTER_CLIENT_PUBLISH);
                    }

                    @Override
                    public void beforeRequestPublish() {
                        pauseIf(RacePoint.BEFORE_REQUEST_PUBLISH);
                    }

                    @Override
                    public void afterRequestPublish() {
                        pauseIf(RacePoint.AFTER_REQUEST_PUBLISH);
                    }

                    @Override
                    public void beforeFuturePublish() {
                        pauseIf(RacePoint.BEFORE_FUTURE_PUBLISH);
                    }

                    @Override
                    public void afterFuturePublish() {
                        pauseIf(RacePoint.AFTER_FUTURE_PUBLISH);
                    }
                };

                WebhookTransportClient client = new WebhookTransportClient(factory, reader, executor, probe);
                AtomicReference<Throwable> thrown = new AtomicReference<>();
                CountDownLatch done = new CountDownLatch(1);

                Thread runner = new Thread(() -> {
                    try {
                        client.execute(spec, control);
                    } catch (Throwable t) {
                        thrown.set(t);
                    } finally {
                        done.countDown();
                    }
                });
                runner.start();

                assertThat(reached.await(2, TimeUnit.SECONDS)).isTrue();
                control.cancel();
                cancelled.countDown();
                assertThat(done.await(2, TimeUnit.SECONDS)).isTrue();

                assertThat(thrown.get())
                        .as("Race point %s should fail with CANCELLED", point)
                        .isInstanceOf(WebhookTransportException.class)
                        .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                                .isEqualTo(WebhookTransportException.Kind.CANCELLED));
                assertThat(serverHits.get() - hitsBefore)
                        .as("Race point %s must not send or accept any HTTP request", point)
                        .isZero();
            }

            // None of the pre-send/post-submit cancelled races should have sent an HTTP request
            assertThat(serverHits.get()).isZero();
            assertThat(executor.shutdownAndAwait(Duration.ofSeconds(2))).isTrue();
            assertThat(executor.getActiveCount()).isZero();
        }
    }

    @Test
    void cancellingActiveExecutionDoesNotAffectConcurrentIndependentExecution() throws Exception {
        CountDownLatch slowAccepted = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);

        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(4)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket socket = server.accept();
                        Thread worker = new Thread(() -> {
                            try (socket) {
                                BufferedReader reader = new BufferedReader(
                                        new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                                String requestLine = reader.readLine();
                                String line;
                                while ((line = reader.readLine()) != null && !line.isEmpty()) {
                                    // drain
                                }
                                if (requestLine != null && requestLine.contains("/slow")) {
                                    slowAccepted.countDown();
                                    releaseSlow.await(5, TimeUnit.SECONDS);
                                    return;
                                }
                                OutputStream out = socket.getOutputStream();
                                out.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
                                        .getBytes(StandardCharsets.US_ASCII));
                                out.flush();
                            } catch (Exception ignored) {
                                // Expected on abort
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
            }, "test-isolation-server");
            serverThread.setDaemon(true);
            serverThread.start();

            WebhookTransportOptions options = WebhookTransportOptions.defaults();
            WebhookHttpClientFactory factory = new WebhookHttpClientFactory(
                    options, DefaultClientTlsStrategy.createDefault(), host -> port);
            WebhookTransportClient client = new WebhookTransportClient(
                    factory, new WebhookResponseReader(options), executor);
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(new ObjectMapper()), options);

            ExecutionControl slowControl = ExecutionControl.unbounded();
            AtomicReference<Throwable> slowError = new AtomicReference<>();
            CountDownLatch slowDone = new CountDownLatch(1);

            Thread slowRunner = new Thread(() -> {
                try {
                    client.execute(parser.parse(localTarget("/slow"), Map.of("method", "GET")), slowControl);
                } catch (Throwable t) {
                    slowError.set(t);
                } finally {
                    slowDone.countDown();
                }
            });
            slowRunner.start();

            assertThat(slowAccepted.await(2, TimeUnit.SECONDS)).isTrue();

            // Cancel slow execution, then verify independent fast execution succeeds cleanly
            slowControl.cancel();
            assertThat(slowDone.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(slowError.get())
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.CANCELLED));

            WebhookTransportResponse fastResponse = client.execute(
                    parser.parse(localTarget("/fast"), Map.of("method", "GET")),
                    ExecutionControl.unbounded());
            assertThat(fastResponse.statusCode()).isEqualTo(200);

            releaseSlow.countDown();
            assertThat(executor.shutdownAndAwait(Duration.ofSeconds(2))).isTrue();
            assertThat(executor.getActiveCount()).isZero();
        }
    }
}
