package com.runweave.worker.handler.webhook;

/**
 * Immutable transport limits and timeout bounds for HTTP webhook execution.
 */
public record WebhookTransportOptions(
        int connectTimeoutMs,
        int connectionRequestTimeoutMs,
        int defaultTimeoutMs,
        int maxTimeoutMs,
        int maxRequestBodyBytes,
        int maxResponseBodyBytes,
        int maxResponseHeaderBytes,
        int maxRequestHeaderCount,
        int maxRequestHeaderNameLength,
        int maxRequestHeaderValueLength,
        int maxTotalRequestHeaderBytes
) {

    public static final int DEFAULT_CONNECT_TIMEOUT_MS = 5_000;
    public static final int DEFAULT_CONNECTION_REQUEST_TIMEOUT_MS = 2_000;
    public static final int DEFAULT_TIMEOUT_MS = 15_000;
    public static final int DEFAULT_MAX_TIMEOUT_MS = 60_000;
    public static final int DEFAULT_MAX_REQUEST_BODY_BYTES = 262_144;
    public static final int DEFAULT_MAX_RESPONSE_BODY_BYTES = 65_536;
    public static final int DEFAULT_MAX_RESPONSE_HEADER_BYTES = 16_384;
    public static final int DEFAULT_MAX_REQUEST_HEADER_COUNT = 32;
    public static final int DEFAULT_MAX_REQUEST_HEADER_NAME_LENGTH = 128;
    public static final int DEFAULT_MAX_REQUEST_HEADER_VALUE_LENGTH = 4_096;
    public static final int DEFAULT_MAX_TOTAL_REQUEST_HEADER_BYTES = 16_384;

    public WebhookTransportOptions {
        requireRange(connectTimeoutMs, 1, 60_000, "connectTimeoutMs");
        requireRange(connectionRequestTimeoutMs, 1, 30_000, "connectionRequestTimeoutMs");
        requireRange(defaultTimeoutMs, 1, 300_000, "defaultTimeoutMs");
        requireRange(maxTimeoutMs, defaultTimeoutMs, 300_000, "maxTimeoutMs");
        requireRange(maxRequestBodyBytes, 1, 1_048_576, "maxRequestBodyBytes");
        requireRange(maxResponseBodyBytes, 1, 1_048_576, "maxResponseBodyBytes");
        requireRange(maxResponseHeaderBytes, 1, 65_536, "maxResponseHeaderBytes");
        requireRange(maxRequestHeaderCount, 1, 128, "maxRequestHeaderCount");
        requireRange(maxRequestHeaderNameLength, 1, 512, "maxRequestHeaderNameLength");
        requireRange(maxRequestHeaderValueLength, 1, 16_384, "maxRequestHeaderValueLength");
        requireRange(maxTotalRequestHeaderBytes, 1, 65_536, "maxTotalRequestHeaderBytes");
    }

    public static WebhookTransportOptions defaults() {
        return new WebhookTransportOptions(
                DEFAULT_CONNECT_TIMEOUT_MS,
                DEFAULT_CONNECTION_REQUEST_TIMEOUT_MS,
                DEFAULT_TIMEOUT_MS,
                DEFAULT_MAX_TIMEOUT_MS,
                DEFAULT_MAX_REQUEST_BODY_BYTES,
                DEFAULT_MAX_RESPONSE_BODY_BYTES,
                DEFAULT_MAX_RESPONSE_HEADER_BYTES,
                DEFAULT_MAX_REQUEST_HEADER_COUNT,
                DEFAULT_MAX_REQUEST_HEADER_NAME_LENGTH,
                DEFAULT_MAX_REQUEST_HEADER_VALUE_LENGTH,
                DEFAULT_MAX_TOTAL_REQUEST_HEADER_BYTES
        );
    }

    private static void requireRange(int value, int min, int max, String name) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
    }
}
