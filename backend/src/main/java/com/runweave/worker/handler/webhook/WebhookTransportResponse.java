package com.runweave.worker.handler.webhook;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Bounded transport-level HTTP webhook response metadata without raw response body retention.
 */
public record WebhookTransportResponse(
        int statusCode,
        Map<String, String> headers,
        long bytesRead,
        long durationMillis,
        boolean bodyOverflow
) {

    public WebhookTransportResponse {
        if (bytesRead < 0) {
            throw new IllegalArgumentException("bytesRead must be >= 0");
        }
        if (durationMillis < 0) {
            throw new IllegalArgumentException("durationMillis must be >= 0");
        }
        headers = headers == null || headers.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }
}
