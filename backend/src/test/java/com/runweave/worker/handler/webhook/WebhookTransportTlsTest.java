package com.runweave.worker.handler.webhook;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.worker.handler.ExecutionControl;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.DefaultHostnameVerifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookTransportTlsTest {

    @TempDir
    Path tempDir;

    private static SSLContext createEphemeralTlsContext(Path tempDir, String sanDnsName) throws Exception {
        Path keystorePath = tempDir.resolve("test-keystore.p12");
        char[] password = "changeit".toCharArray();

        ProcessBuilder pb = new ProcessBuilder(
                "keytool",
                "-genkeypair",
                "-alias", "webhook-test",
                "-keyalg", "RSA",
                "-keysize", "2048",
                "-validity", "1",
                "-storetype", "PKCS12",
                "-keystore", keystorePath.toString(),
                "-storepass", new String(password),
                "-keypass", new String(password),
                "-dname", "CN=" + sanDnsName,
                "-ext", "SAN=dns:" + sanDnsName
        );
        pb.redirectErrorStream(true);
        Process process = pb.start();
        String toolOutput = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exit = process.waitFor();
        if (exit != 0) {
            throw new IllegalStateException("keytool failed (" + exit + "): " + toolOutput);
        }

        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keystorePath)) {
            keyStore.load(in, password);
        }

        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, password);

        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(keyStore);

        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        return sslContext;
    }

    @Test
    void verifiesHostnameSniAndDefaultProductionTruststore() throws Exception {
        SSLContext testSslContext = createEphemeralTlsContext(tempDir, "hooks.example.test");
        SSLServerSocketFactory ssf = testSslContext.getServerSocketFactory();
        AtomicReference<String> observedSni = new AtomicReference<>();

        try (SSLServerSocket server = (SSLServerSocket) ssf.createServerSocket(
                0, 50, InetAddress.getByName("127.0.0.1"));
             WebhookTransportExecutor executor = new WebhookTransportExecutor(4)) {
            int port = server.getLocalPort();
            Thread serverThread = new Thread(() -> {
                while (!server.isClosed()) {
                    try (SSLSocket socket = (SSLSocket) server.accept()) {
                        socket.startHandshake();
                        if (socket.getSession() instanceof ExtendedSSLSession extendedSession) {
                            for (SNIServerName sni : extendedSession.getRequestedServerNames()) {
                                if (sni instanceof SNIHostName hostName) {
                                    observedSni.set(hostName.getAsciiName());
                                }
                            }
                        }
                        BufferedReader reader = new BufferedReader(
                                new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                        String line;
                        while ((line = reader.readLine()) != null && !line.isEmpty()) {
                            // Drain headers
                        }
                        OutputStream out = socket.getOutputStream();
                        out.write("HTTP/1.1 204 No Content\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                        out.flush();
                    } catch (Exception ignored) {
                        if (server.isClosed()) {
                            break;
                        }
                    }
                }
            }, "test-tls-server");
            serverThread.setDaemon(true);
            serverThread.start();

            WebhookTransportOptions options = WebhookTransportOptions.defaults();
            WebhookPayloadParser parser = new WebhookPayloadParser(
                    new BoundedJsonRequestSerializer(new ObjectMapper()), options);
            WebhookResponseReader reader = new WebhookResponseReader(options);

            // 1. Matching SAN + trusted ephemeral test CA succeeds and sends SNI
            WebhookHttpClientFactory trustedFactory = new WebhookHttpClientFactory(
                    options, new DefaultClientTlsStrategy(testSslContext, new DefaultHostnameVerifier()), host -> port);
            WebhookTransportClient trustedClient = new WebhookTransportClient(trustedFactory, reader, executor);

            ValidatedWebhookTarget matchingTarget = new ValidatedWebhookTarget(
                    URI.create("https://hooks.example.test/events"),
                    "hooks.example.test",
                    443,
                    List.of(InetAddress.getByName("127.0.0.1"))
            );
            WebhookTransportResponse ok = trustedClient.execute(
                    parser.parse(matchingTarget, Map.of("method", "GET")), ExecutionControl.unbounded());
            assertThat(ok.statusCode()).isEqualTo(204);
            assertThat(observedSni.get()).isEqualTo("hooks.example.test");

            // 2. Wrong hostname fails hostname verification even when CA is trusted
            ValidatedWebhookTarget wrongHostTarget = new ValidatedWebhookTarget(
                    URI.create("https://wrong.example.test/events"),
                    "wrong.example.test",
                    443,
                    List.of(InetAddress.getByName("127.0.0.1"))
            );
            assertThatThrownBy(() -> trustedClient.execute(
                    parser.parse(wrongHostTarget, Map.of("method", "GET")), ExecutionControl.unbounded()))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.TLS_FAILED));

            // 3. Default production truststore (JVM default) rejects untrusted ephemeral CA
            WebhookHttpClientFactory defaultProdFactory = new WebhookHttpClientFactory(
                    options, DefaultClientTlsStrategy.createDefault(), host -> port);
            WebhookTransportClient prodClient = new WebhookTransportClient(defaultProdFactory, reader, executor);
            assertThatThrownBy(() -> prodClient.execute(
                    parser.parse(matchingTarget, Map.of("method", "GET")), ExecutionControl.unbounded()))
                    .isInstanceOf(WebhookTransportException.class)
                    .satisfies(ex -> assertThat(((WebhookTransportException) ex).getKind())
                            .isEqualTo(WebhookTransportException.Kind.TLS_FAILED));
        }
    }
}
