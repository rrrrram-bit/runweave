package com.runweave.worker.handler.webhook;

import com.runweave.common.security.ValidatedWebhookTarget;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable validated HTTP webhook request specification with defensive byte-array copying.
 */
public record WebhookRequestSpec(
        ValidatedWebhookTarget target,
        String method,
        Map<String, String> headers,
        byte[] body,
        String contentType,
        int timeoutMs
) {

    public WebhookRequestSpec {
        Objects.requireNonNull(target, "target must not be null");
        if (method == null || method.isBlank()) {
            throw new IllegalArgumentException("method must not be blank");
        }
        if (timeoutMs < 1) {
            throw new IllegalArgumentException("timeoutMs must be >= 1");
        }
        headers = headers == null || headers.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        body = body == null ? null : body.clone();
    }

    @Override
    public byte[] body() {
        return body == null ? null : body.clone();
    }
}
