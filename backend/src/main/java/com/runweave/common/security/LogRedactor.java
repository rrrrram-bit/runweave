package com.runweave.common.security;

import java.util.Set;
import java.util.regex.Pattern;

public final class LogRedactor {

    private static final Pattern QUERY_SECRET_PATTERN = Pattern.compile(
            "([?&](?:token|key|api_key|apikey|secret|password|auth)=)[^&\\s]+",
            Pattern.CASE_INSENSITIVE
    );

    private static final Pattern BEARER_PATTERN = Pattern.compile(
            "(Bearer\\s+)[A-Za-z0-9._-]+",
            Pattern.CASE_INSENSITIVE
    );

    private static final Set<String> SENSITIVE_HEADERS = Set.of(
            "authorization", "cookie", "set-cookie", "x-api-key", "x-auth-token", "proxy-authorization"
    );

    private LogRedactor() {}

    public static String redact(String input) {
        if (input == null || input.isBlank()) {
            return input;
        }
        String result = QUERY_SECRET_PATTERN.matcher(input).replaceAll("$1[REDACTED]");
        return BEARER_PATTERN.matcher(result).replaceAll("$1[REDACTED]");
    }

    public static boolean isSensitiveHeader(String headerName) {
        return headerName != null && SENSITIVE_HEADERS.contains(headerName.toLowerCase());
    }
}
