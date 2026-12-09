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
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PinnedDnsResolverTest {

    @Test
    void resolvesPinnedAddressesInOrderAndRejectsUnexpectedHostnames() throws Exception {
        InetAddress ip1 = InetAddress.getByName("93.184.216.34");
        InetAddress ip2 = InetAddress.getByName("93.184.216.35");

        PinnedDnsResolver resolver = new PinnedDnsResolver("Hooks.Example.COM", List.of(ip1, ip2));

        InetAddress[] resolved = resolver.resolve("hooks.example.com");
        assertThat(resolved).containsExactly(ip1, ip2);
        // Defensive copy check
        resolved[0] = InetAddress.getByName("127.0.0.1");
        assertThat(resolver.resolve("hooks.example.com")).containsExactly(ip1, ip2);

        assertThat(resolver.resolveCanonicalHostname("HOOKS.EXAMPLE.COM")).isEqualTo("hooks.example.com");

        assertThatThrownBy(() -> resolver.resolve("evil.example.com"))
                .isInstanceOf(UnknownHostException.class);
        assertThatThrownBy(() -> resolver.resolveCanonicalHostname("evil.example.com"))
                .isInstanceOf(UnknownHostException.class);
        assertThatThrownBy(() -> resolver.resolve(null))
                .isInstanceOf(UnknownHostException.class);

        assertThatThrownBy(() -> new PinnedDnsResolver(" ", List.of(ip1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PinnedDnsResolver("hooks.example.com", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PinnedDnsResolver("hooks.example.com", Collections.singletonList(null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void supportsMultiplePinnedAddressFailoverBeforeSendAndNeverReusesConnectionsAcrossExecutions()
            throws Exception {
        // Reserve and immediately close a port so connecting to 127.0.0.1 fails with connection refused,
        // or bind server on 127.0.0.1 and use an unreachable/refused address first.
        // Using a closed port on 127.0.0.1 won't work if port differs, so bind server on 127.0.0.1
        // and use 127.0.0.2 (or ::1 if unavailable) — better: use two local loopback addresses where
        // 127.0.0.2 is NOT listening on that port and 127.0.0.1 IS listening on that port.
        AtomicInteger connectionCount = new AtomicInteger();
        List<String> receivedHosts = Collections.synchronizedList(new ArrayList<>());

        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(4)) {
            int port = server.getLocalPort();
            Thread acceptThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try (Socket socket = server.accept()) {
                        connectionCount.incrementAndGet();
                        BufferedReader reader = new BufferedReader(
                                new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                        String line;
                        while ((line = reader.readLine()) != null && !line.isEmpty()) {
                            if (line.toLowerCase().startsWith("host:")) {
                                receivedHosts.add(line.substring(5).trim());
                            }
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
            }, "test-pinned-dns-server");
            acceptThread.setDaemon(true);
            acceptThread.start();

            WebhookTransportOptions options = WebhookTransportOptions.defaults();
            WebhookHttpClientFactory factory = new WebhookHttpClientFactory(
                    options, DefaultClientTlsStrategy.createDefault(), host -> port);
            WebhookTransportClient client = new WebhookTransportClient(
                    factory, new WebhookResponseReader(options), executor);
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(new ObjectMapper()), options);

            // First IP (127.0.0.2) is not listening on port; second IP (127.0.0.1) is listening.
            ValidatedWebhookTarget target = new ValidatedWebhookTarget(
                    URI.create("http://hooks.example.test/cb"),
                    "hooks.example.test",
                    80,
                    List.of(InetAddress.getByName("127.0.0.2"), InetAddress.getByName("127.0.0.1"))
            );
            WebhookRequestSpec spec = parser.parse(target, Map.of("method", "GET"));

            WebhookTransportResponse r1 = client.execute(spec, ExecutionControl.unbounded());
            WebhookTransportResponse r2 = client.execute(spec, ExecutionControl.unbounded());

            assertThat(r1.statusCode()).isEqualTo(200);
            assertThat(r2.statusCode()).isEqualTo(200);
            // Two separate executions must open two separate connections (no pooling across executions)
            assertThat(connectionCount.get()).isEqualTo(2);
            assertThat(receivedHosts).containsExactly(
                    "hooks.example.test",
                    "hooks.example.test");
        }
    }
}
