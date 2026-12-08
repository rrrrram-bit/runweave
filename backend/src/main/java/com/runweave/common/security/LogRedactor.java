package com.runweave.common.security;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

public final class LogRedactor {

    static final int MAX_METADATA_DEPTH = 32;
    private static final String REDACTED = "[REDACTED]";
    private static final String CYCLIC_MARKER = "[CYCLIC_REF]";
    private static final String MAX_DEPTH_MARKER = "[MAX_DEPTH_EXCEEDED]";

    private static final String SECRET_KEYS_GROUP =
            "password|passwd|secret|token|access_token|refresh_token|api_key|apikey|"
                    + "client_secret|private_key|authorization|x-api-key|x-auth-token|proxy-authorization|cookie|set-cookie";

    private static final Pattern QUERY_SECRET_PATTERN = Pattern.compile(
            "([?&](?:token|key|api_key|apikey|secret|password|auth)=)[^&\\s]+",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern AUTH_HEADER_SCHEME_PATTERN = Pattern.compile(
            "(\\b(?:authorization|proxy-authorization)\\s*[:=]\\s*[\"']?(?:Bearer|Basic)\\s+)[^\"'\\s,;}\\]]+",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern BEARER_PATTERN = Pattern.compile(
            "(\\bBearer\\s+)[A-Za-z0-9._~+/=-]+",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern DOUBLE_QUOTED_SECRET_PATTERN = Pattern.compile(
            "((?:\"|')?\\b(?:" + SECRET_KEYS_GROUP + ")(?:\"|')?\\s*[:=]\\s*\")(?:\\\\.|[^\"\\\\])*(\")",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern SINGLE_QUOTED_SECRET_PATTERN = Pattern.compile(
            "((?:\"|')?\\b(?:" + SECRET_KEYS_GROUP + ")(?:\"|')?\\s*[:=]\\s*')(?:\\\\.|[^'\\\\])*(')",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern UNQUOTED_KEY_VALUE_PATTERN = Pattern.compile(
            "(\\b(?:" + SECRET_KEYS_GROUP + ")\\s*[:=]\\s*)(?!(?:Bearer|Basic)\\s+\\[REDACTED\\])[^\"'\\s,;}\\]]+",
            Pattern.CASE_INSENSITIVE
    );

    private static final Set<String> SENSITIVE_HEADERS = Set.of(
            "authorization", "cookie", "set-cookie", "x-api-key", "x-auth-token", "proxy-authorization"
    );

    private static final Set<String> SENSITIVE_KEY_TOKENS = Set.of(
            "password", "passwd", "secret", "token", "apikey", "api_key",
            "authorization", "cookie", "set-cookie", "x-api-key", "x-auth-token",
            "proxy-authorization", "private_key", "privatekey", "client_secret", "credentials"
    );

    private LogRedactor() {}

    public static String redact(String input) {
        if (input == null || input.isBlank()) {
            return input;
        }
        String result = QUERY_SECRET_PATTERN.matcher(input).replaceAll("$1" + REDACTED);
        result = AUTH_HEADER_SCHEME_PATTERN.matcher(result).replaceAll("$1" + REDACTED);
        result = BEARER_PATTERN.matcher(result).replaceAll("$1" + REDACTED);
        result = DOUBLE_QUOTED_SECRET_PATTERN.matcher(result).replaceAll("$1" + REDACTED + "$2");
        result = SINGLE_QUOTED_SECRET_PATTERN.matcher(result).replaceAll("$1" + REDACTED + "$2");
        return UNQUOTED_KEY_VALUE_PATTERN.matcher(result).replaceAll("$1" + REDACTED);
    }

    public static boolean isSensitiveHeader(String headerName) {
        return headerName != null && SENSITIVE_HEADERS.contains(headerName.toLowerCase(Locale.ROOT));
    }

    public static boolean isSensitiveKey(String key) {
        if (key == null || key.isBlank()) {
            return false;
        }
        String normalized = key.trim().toLowerCase(Locale.ROOT);
        if (SENSITIVE_KEY_TOKENS.contains(normalized) || SENSITIVE_HEADERS.contains(normalized)) {
            return true;
        }
        return normalized.contains("password")
                || normalized.contains("secret")
                || normalized.contains("token")
                || normalized.contains("api_key")
                || normalized.contains("apikey")
                || normalized.contains("authorization")
                || normalized.contains("private_key")
                || normalized.contains("privatekey");
    }

    public static Map<String, Object> redactMetadata(Map<String, Object> metadata) {
        if (metadata == null) {
            return null;
        }
        if (metadata.isEmpty()) {
            return Map.of();
        }
        IdentityHashMap<Object, Boolean> visiting = new IdentityHashMap<>();
        return redactMap(metadata, 0, visiting);
    }

    private static Map<String, Object> redactMap(
            Map<?, ?> metadata,
            int depth,
            IdentityHashMap<Object, Boolean> visiting
    ) {
        if (visiting.put(metadata, Boolean.TRUE) != null) {
            return Map.of("_redacted", CYCLIC_MARKER);
        }
        try {
            Map<String, Object> sanitized = new LinkedHashMap<>(metadata.size());
            for (Map.Entry<?, ?> entry : metadata.entrySet()) {
                String key = entry.getKey() == null ? "null" : String.valueOf(entry.getKey());
                Object value = entry.getValue();
                if (isSensitiveKey(key)) {
                    sanitized.put(key, REDACTED);
                } else {
                    sanitized.put(key, redactValue(value, depth + 1, visiting));
                }
            }
            return Collections.unmodifiableMap(sanitized);
        } finally {
            visiting.remove(metadata);
        }
    }

    private static Object redactValue(
            Object value,
            int depth,
            IdentityHashMap<Object, Boolean> visiting
    ) {
        if (value == null) {
            return null;
        }
        if (value instanceof String str) {
            return redact(str);
        }
        if (isSafeScalar(value)) {
            return value;
        }
        if (depth > MAX_METADATA_DEPTH) {
            return MAX_DEPTH_MARKER;
        }
        if (value instanceof Map<?, ?> nestedMap) {
            if (visiting.containsKey(nestedMap)) {
                return CYCLIC_MARKER;
            }
            return redactMap(nestedMap, depth, visiting);
        }
        if (value instanceof Collection<?> collection) {
            if (visiting.put(collection, Boolean.TRUE) != null) {
                return CYCLIC_MARKER;
            }
            try {
                List<Object> sanitizedList = new ArrayList<>(collection.size());
                for (Object item : collection) {
                    sanitizedList.add(redactValue(item, depth + 1, visiting));
                }
                return Collections.unmodifiableList(sanitizedList);
            } finally {
                visiting.remove(collection);
            }
        }
        return "[UNSUPPORTED_TYPE:" + value.getClass().getSimpleName() + "]";
    }

    private static boolean isSafeScalar(Object value) {
        return value instanceof Boolean
                || value instanceof Integer
                || value instanceof Long
                || value instanceof Double
                || value instanceof Float
                || value instanceof Short
                || value instanceof Byte
                || value instanceof BigInteger
                || value instanceof BigDecimal
                || value instanceof UUID
                || value instanceof Instant
                || value instanceof Enum<?>;
    }
}