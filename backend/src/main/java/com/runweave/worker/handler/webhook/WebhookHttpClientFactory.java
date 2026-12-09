package com.runweave.worker.handler.webhook;

import org.apache.hc.client5.http.SchemePortResolver;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.config.TlsConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.io.ManagedHttpClientConnectionFactory;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.DefaultRoutePlanner;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.core5.http.config.Http1Config;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.io.CloseMode;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Builds hardened, isolated per-execution {@link CloseableHttpClient} and
 * {@link PoolingHttpClientConnectionManager} instances.
 */
public final class WebhookHttpClientFactory {

    public static final int MAX_RESPONSE_HEADER_COUNT = 64;
    public static final int MAX_RESPONSE_HEADER_LINE_LENGTH = 8_192;
    public static final int MAX_RESPONSE_EMPTY_LINE_COUNT = 10;

    private final WebhookTransportOptions options;
    private final TlsSocketStrategy tlsSocketStrategy;
    private final SchemePortResolver schemePortResolver;

    public WebhookHttpClientFactory(WebhookTransportOptions options) {
        this(options, DefaultClientTlsStrategy.createDefault(), null);
    }

    WebhookHttpClientFactory(
            WebhookTransportOptions options,
            TlsSocketStrategy tlsSocketStrategy,
            SchemePortResolver schemePortResolver) {
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.tlsSocketStrategy = Objects.requireNonNull(tlsSocketStrategy, "tlsSocketStrategy must not be null");
        this.schemePortResolver = schemePortResolver;
    }

    public ManagedWebhookClient create(PinnedDnsResolver dnsResolver, int effectiveTimeoutMs) {
        Objects.requireNonNull(dnsResolver, "dnsResolver must not be null");
        if (effectiveTimeoutMs < 1) {
            throw new IllegalArgumentException("effectiveTimeoutMs must be >= 1");
        }

        int connectTimeoutMs = Math.min(options.connectTimeoutMs(), effectiveTimeoutMs);
        int connectionRequestTimeoutMs = Math.min(options.connectionRequestTimeoutMs(), effectiveTimeoutMs);

        Http1Config http1Config = Http1Config.custom()
                .setMaxHeaderCount(MAX_RESPONSE_HEADER_COUNT)
                .setMaxLineLength(MAX_RESPONSE_HEADER_LINE_LENGTH)
                .setMaxEmptyLineCount(MAX_RESPONSE_EMPTY_LINE_COUNT)
                .build();

        ManagedHttpClientConnectionFactory connectionFactory = ManagedHttpClientConnectionFactory.builder()
                .http1Config(http1Config)
                .build();

        ConnectionConfig connectionConfig = ConnectionConfig.custom()
                .setConnectTimeout(connectTimeoutMs, TimeUnit.MILLISECONDS)
                .setSocketTimeout(effectiveTimeoutMs, TimeUnit.MILLISECONDS)
                .build();

        TlsConfig tlsConfig = TlsConfig.custom()
                .setHandshakeTimeout(connectTimeoutMs, TimeUnit.MILLISECONDS)
                .setVersionPolicy(HttpVersionPolicy.FORCE_HTTP_1)
                .build();

        PoolingHttpClientConnectionManagerBuilder cmBuilder = PoolingHttpClientConnectionManagerBuilder.create()
                .setMaxConnTotal(1)
                .setMaxConnPerRoute(1)
                .setDnsResolver(dnsResolver)
                .setConnectionFactory(connectionFactory)
                .setDefaultConnectionConfig(connectionConfig)
                .setDefaultTlsConfig(tlsConfig)
                .setTlsSocketStrategy(tlsSocketStrategy);
        if (schemePortResolver != null) {
            cmBuilder.setSchemePortResolver(schemePortResolver);
        }
        PoolingHttpClientConnectionManager connectionManager = cmBuilder.build();

        RequestConfig requestConfig = RequestConfig.custom()
                .setAuthenticationEnabled(false)
                .setRedirectsEnabled(false)
                .setContentCompressionEnabled(false)
                .setHardCancellationEnabled(true)
                .setConnectionRequestTimeout(connectionRequestTimeoutMs, TimeUnit.MILLISECONDS)
                .setResponseTimeout(effectiveTimeoutMs, TimeUnit.MILLISECONDS)
                .build();

        CloseableHttpClient httpClient = HttpClientBuilder.create()
                .setConnectionManager(connectionManager)
                .setConnectionManagerShared(false)
                .setRoutePlanner(new DefaultRoutePlanner(schemePortResolver))
                .disableRedirectHandling()
                .disableAutomaticRetries()
                .disableCookieManagement()
                .disableAuthCaching()
                .disableContentCompression()
                .disableConnectionState()
                .disableDefaultUserAgent()
                .setDefaultRequestConfig(requestConfig)
                .build();

        return new ManagedWebhookClient(httpClient, connectionManager);
    }

    /**
     * Owns a per-execution {@link CloseableHttpClient} and its dedicated
     * {@link PoolingHttpClientConnectionManager}.
     */
    public static final class ManagedWebhookClient implements AutoCloseable {

        private final CloseableHttpClient client;
        private final PoolingHttpClientConnectionManager connectionManager;

        ManagedWebhookClient(CloseableHttpClient client, PoolingHttpClientConnectionManager connectionManager) {
            this.client = Objects.requireNonNull(client, "client must not be null");
            this.connectionManager = Objects.requireNonNull(connectionManager, "connectionManager must not be null");
        }

        public CloseableHttpClient client() {
            return client;
        }

        PoolingHttpClientConnectionManager connectionManager() {
            return connectionManager;
        }

        public void closeImmediate() {
            try {
                client.close(CloseMode.IMMEDIATE);
            } finally {
                connectionManager.close(CloseMode.IMMEDIATE);
            }
        }

        @Override
        public void close() {
            closeImmediate();
        }
    }
}
