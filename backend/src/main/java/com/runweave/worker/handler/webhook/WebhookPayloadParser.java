package com.runweave.worker.handler.webhook;

import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.worker.handler.InvalidJobPayloadException;
import org.apache.hc.core5.http.ContentType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Parses and validates {@code HTTP_WEBHOOK} request payloads into an immutable {@link WebhookRequestSpec}.
 */
public final class WebhookPayloadParser {

    public static final String DEFAULT_METHOD = "POST";
    public static final String DEFAULT_TEXT_CONTENT_TYPE = "text/plain; charset=UTF-8";
    public static final String DEFAULT_JSON_CONTENT_TYPE = "application/json";

    private static final Set<String> ALLOWED_METHODS = Set.of("GET", "POST", "PUT", "PATCH", "DELETE");

    private static final Set<String> PROHIBITED_HEADERS = Set.of(
            "host",
            "content-length",
            "transfer-encoding",
            "connection",
            "keep-alive",
            "proxy-authorization",
            "proxy-connection",
            "proxy-authenticate",
            "te",
            "trailer",
            "upgrade",
            "forwarded",
            "expect"
    );

    private final BoundedJsonRequestSerializer serializer;
    private final WebhookTransportOptions options;

    public WebhookPayloadParser(BoundedJsonRequestSerializer serializer, WebhookTransportOptions options) {
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
        this.options = Objects.requireNonNull(options, "options must not be null");
    }

    public WebhookRequestSpec parse(ValidatedWebhookTarget target, Map<String, Object> payload) {
        Objects.requireNonNull(target, "target must not be null");
        Map<String, Object> safePayload = payload == null ? Map.of() : payload;

        String method = parseMethod(safePayload.get("method"));
        int timeoutMs = parseTimeoutMs(safePayload.get("timeoutMs"));
        Map<String, String> headers = parseHeaders(safePayload.get("headers"));

        Object rawBody = safePayload.get("body");
        byte[] bodyBytes = null;
        String defaultContentType = null;

        if (rawBody != null) {
            if (rawBody instanceof String strBody) {
                if (("GET".equals(method) || "DELETE".equals(method)) && !strBody.isEmpty()) {
                    throw new InvalidJobPayloadException("HTTP " + method + " requests must not carry a non-empty body");
                }
                if (!strBody.isEmpty()) {
                    bodyBytes = serializer.serializeUtf8String(strBody, options.maxRequestBodyBytes());
                    defaultContentType = DEFAULT_TEXT_CONTENT_TYPE;
                }
            } else if (rawBody instanceof Map<?, ?> || rawBody instanceof List<?>) {
                if ("GET".equals(method) || "DELETE".equals(method)) {
                    throw new InvalidJobPayloadException("HTTP " + method + " requests must not carry a body");
                }
                bodyBytes = serializer.serializeJson(rawBody, options.maxRequestBodyBytes());
                defaultContentType = DEFAULT_JSON_CONTENT_TYPE;
            } else {
                throw new InvalidJobPayloadException(
                        "Webhook 'body' must be a string, JSON object, or JSON array");
            }
        }

        String effectiveContentType = resolveContentType(headers, defaultContentType);
        return new WebhookRequestSpec(target, method, headers, bodyBytes, effectiveContentType, timeoutMs);
    }

    private String parseMethod(Object rawMethod) {
        if (rawMethod == null) {
            return DEFAULT_METHOD;
        }
        if (!(rawMethod instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Webhook 'method' must be a non-blank string");
        }
        String normalized = str.trim().toUpperCase(Locale.ROOT);
        if (!ALLOWED_METHODS.contains(normalized)) {
            throw new InvalidJobPayloadException("Unsupported HTTP method: " + normalized);
        }
        return normalized;
    }

    private int parseTimeoutMs(Object rawTimeout) {
        if (rawTimeout == null) {
            return options.defaultTimeoutMs();
        }
        int val = toExactInt(rawTimeout, "timeoutMs");
        if (val < 1_000 || val > options.maxTimeoutMs()) {
            throw new InvalidJobPayloadException(
                    "Payload field 'timeoutMs' must be between 1000 and " + options.maxTimeoutMs());
        }
        return val;
    }

    private Map<String, String> parseHeaders(Object rawHeaders) {
        if (rawHeaders == null) {
            return Map.of();
        }
        if (!(rawHeaders instanceof Map<?, ?> rawMap)) {
            throw new InvalidJobPayloadException("Webhook 'headers' must be an object map");
        }
        if (rawMap.size() > options.maxRequestHeaderCount()) {
            throw new InvalidJobPayloadException(
                    "Webhook 'headers' exceeds maximum count of " + options.maxRequestHeaderCount());
        }

        Map<String, String> validated = new LinkedHashMap<>(rawMap.size());
        Set<String> seenLowerNames = new HashSet<>(rawMap.size());
        int totalHeaderBytes = 0;

        for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
            if (!(entry.getKey() instanceof String rawName)) {
                throw new InvalidJobPayloadException("Webhook header name must be a string");
            }
            if (!(entry.getValue() instanceof String rawValue)) {
                throw new InvalidJobPayloadException("Webhook header value for '" + rawName + "' must be a string");
            }

            validateHeaderName(rawName);
            validateHeaderValue(rawName, rawValue);

            String lowerName = rawName.toLowerCase(Locale.ROOT);
            if (!seenLowerNames.add(lowerName)) {
                throw new InvalidJobPayloadException("Duplicate HTTP header name: " + rawName);
            }
            if (isProhibitedHeader(lowerName)) {
                throw new InvalidJobPayloadException("Prohibited HTTP header: " + rawName);
            }

            // HTTP/1.1 wire bytes: "<name>: <value>\r\n" using strict printable ASCII
            totalHeaderBytes += rawName.length() + rawValue.length() + 4;
            if (totalHeaderBytes > options.maxTotalRequestHeaderBytes()) {
                throw new InvalidJobPayloadException(
                        "Webhook headers exceed maximum total wire size of "
                                + options.maxTotalRequestHeaderBytes() + " bytes");
            }
            validated.put(rawName, rawValue);
        }
        return validated;
    }

    private void validateHeaderName(String name) {
        if (name.isEmpty() || name.length() > options.maxRequestHeaderNameLength()) {
            throw new InvalidJobPayloadException(
                    "Webhook header name length must be between 1 and " + options.maxRequestHeaderNameLength());
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!isHttpTokenChar(c)) {
                throw new InvalidJobPayloadException("Webhook header name contains invalid token character");
            }
        }
    }

    private void validateHeaderValue(String name, String value) {
        if (value.length() > options.maxRequestHeaderValueLength()) {
            throw new InvalidJobPayloadException(
                    "Webhook header value for '" + name + "' exceeds maximum length of "
                            + options.maxRequestHeaderValueLength());
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            // Strict printable ASCII (0x20..0x7E) — rejects CR, LF, NUL, tabs, and non-ASCII
            if (c < 0x20 || c > 0x7E) {
                throw new InvalidJobPayloadException(
                        "Webhook header value for '" + name + "' contains prohibited or non-ASCII characters");
            }
        }
    }

    private static boolean isHttpTokenChar(char c) {
        if ((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
            return true;
        }
        return switch (c) {
            case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~' -> true;
            default -> false;
        };
    }

    private static boolean isProhibitedHeader(String lowerName) {
        return PROHIBITED_HEADERS.contains(lowerName) || lowerName.startsWith("x-forwarded-");
    }

    private static String resolveContentType(Map<String, String> headers, String defaultContentType) {
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if ("content-type".equalsIgnoreCase(entry.getKey())) {
                if (entry.getValue().isBlank()) {
                    throw new InvalidJobPayloadException("Explicit Content-Type header must not be blank");
                }
                try {
                    ContentType.parse(entry.getValue());
                } catch (IllegalArgumentException ex) {
                    throw new InvalidJobPayloadException("Invalid Content-Type header: " + ex.getMessage(), ex);
                }
                return entry.getValue();
            }
        }
        return defaultContentType;
    }

    private static int toExactInt(Object raw, String key) {
        if (!(raw instanceof Number num)) {
            throw new InvalidJobPayloadException("Payload field '" + key + "' must be an integer");
        }
        if (num instanceof Integer i) {
            return i;
        }
        if (num instanceof Short || num instanceof Byte) {
            return num.intValue();
        }
        if (num instanceof Long l) {
            if (l < Integer.MIN_VALUE || l > Integer.MAX_VALUE) {
                throw new InvalidJobPayloadException("Payload field '" + key + "' overflows integer range");
            }
            return l.intValue();
        }
        if (num instanceof BigInteger bi) {
            try {
                return bi.intValueExact();
            } catch (ArithmeticException e) {
                throw new InvalidJobPayloadException("Payload field '" + key + "' overflows integer range", e);
            }
        }
        if (num instanceof BigDecimal bd) {
            try {
                return bd.intValueExact();
            } catch (ArithmeticException e) {
                throw new InvalidJobPayloadException(
                        "Payload field '" + key + "' must be an exact integer within range", e);
            }
        }
        if (num instanceof Double || num instanceof Float) {
            double d = num.doubleValue();
            if (!Double.isFinite(d) || d != Math.rint(d)) {
                throw new InvalidJobPayloadException("Payload field '" + key + "' must be a finite integer");
            }
            if (d < Integer.MIN_VALUE || d > Integer.MAX_VALUE) {
                throw new InvalidJobPayloadException("Payload field '" + key + "' overflows integer range");
            }
            return (int) d;
        }
        throw new InvalidJobPayloadException("Payload field '" + key + "' has unsupported numeric type");
    }
}
