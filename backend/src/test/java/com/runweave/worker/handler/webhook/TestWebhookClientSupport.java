package com.runweave.worker.handler.webhook;

import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;

/**
 * Package-private test helper for routing canonical HTTP requests to an ephemeral local test server port.
 */
public final class TestWebhookClientSupport {

    private TestWebhookClientSupport() {
    }

    public static WebhookHttpClientFactory forLocalPort(WebhookTransportOptions options, int localPort) {
        return new WebhookHttpClientFactory(
                options,
                DefaultClientTlsStrategy.createDefault(),
                host -> localPort
        );
    }
}
