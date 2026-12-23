package com.runweave.common.security;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class LogRedactor {

    static final int MAX_METADATA_DEPTH = 32;
    private static final String REDACTED = "[REDACTED]";
    private static final String CYCLIC_MARKER = "[CYCLIC_REF]";
    private static final String MAX_DEPTH_MARKER = "[MAX_DEPTH_EXCEEDED]";

    private static final Pattern QUERY_PARAM_PATTERN = Pattern.compile(
            "([?&#])([^=&#\\s]+)=([^&#\\s]+)"
    );

    private static final Pattern URL_USERINFO_PATTERN = Pattern.compile(
            "((?:https?|wss?|postgres(?:ql)?|mysql|mongodb(?:\\+srv)?|redis|rediss|amqps?|s?ftp)://)([^:@/\\s]*):([^@/\\s]+)@",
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

    private static final Pattern BASIC_TOKEN_PATTERN = Pattern.compile(
            "(\\bBasic\\s+)([A-Za-z0-9+/]{4,}={0,2})(?=$|[\\s,;}\\]\"'])",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern DOUBLE_QUOTED_KEY_VALUE_PATTERN = Pattern.compile(
            "((?:\"|')?([A-Za-z0-9_.-]+)(?:\"|')?\\s*[:=]\\s*\")((?:\\\\.|[^\"\\\\])*)(\")"
    );

    private static final Pattern SINGLE_QUOTED_KEY_VALUE_PATTERN = Pattern.compile(
            "((?:\"|')?([A-Za-z0-9_.-]+)(?:\"|')?\\s*[:=]\\s*')((?:\\\\.|[^'\\\\])*)(')"
    );

    private static final Pattern UNQUOTED_KEY_VALUE_PATTERN = Pattern.compile(
            "((?:\"|')?([A-Za-z0-9_.-]+)(?:\"|')?\\s*[:=]\\s*)(?!(?:(?:Bearer|Basic)\\s+)?\\[REDACTED\\])([^\"'\\s,;&}\\]]+)"
    );

    private static final Pattern CAMEL_BOUNDARY_PATTERN = Pattern.compile("([a-z0-9])([A-Z])");

    private static final Set<String> SENSITIVE_HEADERS = Set.of(
            "authorization", "cookie", "set-cookie", "x-api-key", "x-auth-token", "proxy-authorization", "x-auth"
    );

    private static final Set<String> SENSITIVE_KEY_TOKENS = Set.of(
            "password", "passwd", "pwd", "passphrase", "secret", "token", "apikey", "api_key",
            "authorization", "cookie", "set_cookie", "x_api_key", "x_auth_token", "x_auth",
            "proxy_authorization", "private_key", "privatekey", "signing_key", "signingkey",
            "access_key", "auth_key", "webhook_key", "encryption_key",
            "client_secret", "credential", "credentials", "signature", "hmac", "jwt", "bearer", "auth", "sig"
    );

    private static final Set<String> SENSITIVE_SUFFIX_TOKENS = Set.of(
            "password", "passwd", "pwd", "passphrase", "secret", "token", "apikey",
            "authorization", "cookie", "credential", "credentials",
            "signature", "hmac", "jwt", "bearer", "privatekey", "signingkey"
    );

    private static final Set<String> SENSITIVE_COMPOUND_KEY_PREFIXES = Set.of(
            "api", "access", "auth", "webhook", "encryption", "decryption",
            "private", "signing", "secret", "master", "session", "client", "consumer", "license"
    );

    private static final Set<String> EXACT_SENSITIVE_QUERY_PARAMS = Set.of(
            "key", "auth", "sig", "session_id", "sessionid"
    );

    private LogRedactor() {}

    public static String redact(String input) {
        if (input == null || input.isBlank()) {
            return input;
        }
        String result = URL_USERINFO_PATTERN.matcher(input).replaceAll("$1$2:" + REDACTED + "@");
        result = redactQueryParams(result);
        result = AUTH_HEADER_SCHEME_PATTERN.matcher(result).replaceAll("$1" + REDACTED);
        result = BEARER_PATTERN.matcher(result).replaceAll("$1" + REDACTED);
        result = redactBasicCredentials(result);
        result = redactQuotedKeyValues(result, DOUBLE_QUOTED_KEY_VALUE_PATTERN);
        result = redactQuotedKeyValues(result, SINGLE_QUOTED_KEY_VALUE_PATTERN);
        return redactUnquotedKeyValues(result);
    }

    private static String redactQueryParams(String input) {
        Matcher matcher = QUERY_PARAM_PATTERN.matcher(input);
        StringBuilder sb = null;
        while (matcher.find()) {
            String paramName = matcher.group(2);
            if (isSensitiveQueryParam(paramName)) {
                if (sb == null) {
                    sb = new StringBuilder(input.length());
                }
                matcher.appendReplacement(sb,
                        Matcher.quoteReplacement(matcher.group(1) + paramName + "=" + REDACTED));
            }
        }
        if (sb == null) {
            return input;
        }
        matcher.appendTail(sb);
        return sb.toString();
    }

    private static String redactQuotedKeyValues(String input, Pattern pattern) {
        Matcher matcher = pattern.matcher(input);
        StringBuilder sb = null;
        while (matcher.find()) {
            String keyName = matcher.group(2);
            if (isSensitiveKey(keyName)) {
                if (sb == null) {
                    sb = new StringBuilder(input.length());
                }
                matcher.appendReplacement(sb,
                        Matcher.quoteReplacement(matcher.group(1) + REDACTED + matcher.group(4)));
            }
        }
        if (sb == null) {
            return input;
        }
        matcher.appendTail(sb);
        return sb.toString();
    }

    private static String redactUnquotedKeyValues(String input) {
        Matcher matcher = UNQUOTED_KEY_VALUE_PATTERN.matcher(input);
        StringBuilder sb = null;
        while (matcher.find()) {
            String keyName = matcher.group(2);
            if (isSensitiveKey(keyName)) {
                if (sb == null) {
                    sb = new StringBuilder(input.length());
                }
                matcher.appendReplacement(sb,
                        Matcher.quoteReplacement(matcher.group(1) + REDACTED));
            }
        }
        if (sb == null) {
            return input;
        }
        matcher.appendTail(sb);
        return sb.toString();
    }

    private static String redactBasicCredentials(String input) {
        Matcher matcher = BASIC_TOKEN_PATTERN.matcher(input);
        StringBuilder sb = null;
        while (matcher.find()) {
            String candidate = matcher.group(2);
            if (looksLikeDecodedBasicCredentials(candidate)) {
                if (sb == null) {
                    sb = new StringBuilder(input.length());
                }
                matcher.appendReplacement(sb, Matcher.quoteReplacement(matcher.group(1) + REDACTED));
            }
        }
        if (sb == null) {
            return input;
        }
        matcher.appendTail(sb);
        return sb.toString();
    }

    private static boolean looksLikeDecodedBasicCredentials(String base64Candidate) {
        if (base64Candidate.length() % 4 != 0) {
            return false;
        }
        try {
            byte[] decoded = Base64.getDecoder().decode(base64Candidate);
            String text = new String(decoded, StandardCharsets.UTF_8);
            int colonIdx = text.indexOf(':');
            if (colonIdx < 0) {
                return false;
            }
            for (int i = 0; i < text.length(); i++) {
                char c = text.charAt(i);
                if (c < 0x20 || c == 0x7F) {
                    return false;
                }
            }
            return true;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    public static boolean isSensitiveHeader(String headerName) {
        if (headerName == null || headerName.isBlank()) {
            return false;
        }
        String lower = headerName.trim().toLowerCase(Locale.ROOT);
        return SENSITIVE_HEADERS.contains(lower) || isSensitiveKey(headerName);
    }

    static boolean isSensitiveQueryParam(String paramName) {
        if (paramName == null || paramName.isBlank()) {
            return false;
        }
        String lower = paramName.trim().toLowerCase(Locale.ROOT).replace('-', '_');
        return EXACT_SENSITIVE_QUERY_PARAMS.contains(lower) || isSensitiveKey(paramName);
    }

    public static boolean isSensitiveKey(String key) {
        if (key == null || key.isBlank()) {
            return false;
        }
        String trimmed = key.trim();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        String canonical = CAMEL_BOUNDARY_PATTERN.matcher(trimmed)
                .replaceAll("$1_$2")
                .toLowerCase(Locale.ROOT)
                .replaceAll("[-.\\s]+", "_");
        if (SENSITIVE_HEADERS.contains(lower) || SENSITIVE_KEY_TOKENS.contains(canonical)) {
            return true;
        }
        if (canonical.contains("password")
                || canonical.contains("passwd")
                || canonical.contains("passphrase")
                || canonical.contains("secret")
                || canonical.contains("apikey")
                || canonical.contains("api_key")
                || canonical.contains("authorization")
                || canonical.contains("private_key")
                || canonical.contains("privatekey")
                || canonical.contains("signing_key")
                || canonical.contains("signingkey")
                || canonical.contains("access_key")
                || canonical.contains("auth_key")
                || canonical.contains("webhook_key")
                || canonical.contains("encryption_key")
                || canonical.contains("credential")
                || canonical.contains("hmac")
                || canonical.contains("jwt")) {
            return true;
        }
        String[] rawSegments = canonical.split("[^a-z0-9]+");
        List<String> segments = new ArrayList<>(rawSegments.length);
        for (String segment : rawSegments) {
            if (!segment.isEmpty()) {
                segments.add(segment);
            }
        }
        if (segments.isEmpty()) {
            return false;
        }
        // Ignore trailing version/index tokens (e.g. bot_token_v2 -> token, webhook_secret_1 -> secret)
        int meaningfulEnd = segments.size() - 1;
        while (meaningfulEnd > 0 && isVersionOrIndexSegment(segments.get(meaningfulEnd))) {
            meaningfulEnd--;
        }
        String lastMeaningful = segments.get(meaningfulEnd);
        if (SENSITIVE_SUFFIX_TOKENS.contains(lastMeaningful)) {
            return true;
        }
        if ("key".equals(lastMeaningful) && meaningfulEnd > 0
                && SENSITIVE_COMPOUND_KEY_PREFIXES.contains(segments.get(meaningfulEnd - 1))) {
            return true;
        }
        return false;
    }

    private static boolean isVersionOrIndexSegment(String segment) {
        if (segment.matches("\\d+")) {
            return true;
        }
        return segment.length() >= 2 && segment.charAt(0) == 'v' && segment.substring(1).matches("\\d+");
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