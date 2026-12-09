package com.runweave.worker.handler.webhook;

import java.util.Objects;

/**
 * Bounded, sanitized transport exception thrown during HTTP webhook execution.
 */
public class WebhookTransportException extends RuntimeException {

    public enum Kind {
        TIMEOUT,
        CANCELLED,
        CONNECT_FAILED,
        TLS_FAILED,
        PROTOCOL_ERROR,
        OVERLOADED,
        IO_ERROR
    }

    private final Kind kind;

    public WebhookTransportException(Kind kind, String message) {
        super(message);
        this.kind = Objects.requireNonNull(kind, "kind must not be null");
    }

    public WebhookTransportException(Kind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = Objects.requireNonNull(kind, "kind must not be null");
    }

    public Kind getKind() {
        return kind;
    }
}
