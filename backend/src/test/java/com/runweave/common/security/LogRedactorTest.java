package com.runweave.common.security;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class LogRedactorTest {

    @Test
    void redactsQueryParamsBearerBasicAndQuotedSecretsWithoutFalsePositives() {
        String raw = "Calling https://api.example.com/hook?token=secret123&mode=fast "
                + "with Authorization: Bearer abc123 "
                + "and Authorization: Basic dXNlcjpwYXNz "
                + "and \"password\": \"my\\\"secret value\" "
                + "and 'password': 'my\\'secret value' "
                + "and api_key=my-secret. "
                + "Basic validation failed";

        String redacted = LogRedactor.redact(raw);

        assertThat(redacted).doesNotContain("secret123");
        assertThat(redacted).doesNotContain("abc123");
        assertThat(redacted).doesNotContain("dXNlcjpwYXNz");
        assertThat(redacted).doesNotContain("secret value");
        assertThat(redacted).doesNotContain("my-secret");
        assertThat(redacted).contains("mode=fast");
        assertThat(redacted).contains("Authorization: Bearer [REDACTED]");
        assertThat(redacted).contains("Authorization: Basic [REDACTED]");
        assertThat(redacted).contains("\"password\": \"[REDACTED]\"");
        assertThat(redacted).contains("'password': '[REDACTED]'");
        assertThat(redacted).contains("api_key=[REDACTED]");
        assertThat(redacted).contains("Basic validation failed");
    }

    @Test
    void redactsSensitiveKeysRecursivelyInMetadataWithoutMutatingInput() {
        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer my-jwt-token");
        headers.put("X-Api-Key", "live-key-999");
        headers.put("Content-Type", "application/json");

        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("source", "crm");
        metadata.put("password", "hunter2");
        metadata.put("client_secret", "top-secret");
        metadata.put("headers", headers);
        metadata.put("notes", List.of("url=https://x.test?api_key=abc123", "ok"));
        metadata.put("nullableField", null);

        Map<String, Object> sanitized = LogRedactor.redactMetadata(metadata);

        // Caller's metadata must remain untouched
        assertThat(metadata.get("password")).isEqualTo("hunter2");
        assertThat(headers.get("Authorization")).isEqualTo("Bearer my-jwt-token");

        assertThat(sanitized.get("source")).isEqualTo("crm");
        assertThat(sanitized.get("password")).isEqualTo("[REDACTED]");
        assertThat(sanitized.get("client_secret")).isEqualTo("[REDACTED]");
        assertThat(sanitized.containsKey("nullableField")).isTrue();
        assertThat(sanitized.get("nullableField")).isNull();

        @SuppressWarnings("unchecked")
        Map<String, Object> sanitizedHeaders = (Map<String, Object>) sanitized.get("headers");
        assertThat(sanitizedHeaders.get("Authorization")).isEqualTo("[REDACTED]");
        assertThat(sanitizedHeaders.get("X-Api-Key")).isEqualTo("[REDACTED]");
        assertThat(sanitizedHeaders.get("Content-Type")).isEqualTo("application/json");

        @SuppressWarnings("unchecked")
        List<Object> sanitizedNotes = (List<Object>) sanitized.get("notes");
        assertThat(sanitizedNotes.get(0).toString()).doesNotContain("abc123").contains("[REDACTED]");
        assertThat(sanitizedNotes.get(1)).isEqualTo("ok");
    }

    @Test
    void handlesCyclesExcessiveDepthAndUnsupportedTypesSafely() {
        Map<String, Object> cyclicMap = new HashMap<>();
        cyclicMap.put("self", cyclicMap);
        List<Object> cyclicList = new ArrayList<>();
        cyclicList.add(cyclicList);
        cyclicMap.put("list", cyclicList);

        Object secretPojo = new Object() {
            @Override
            public String toString() {
                return "LEAKED_SECRET";
            }
        };
        cyclicMap.put("custom", secretPojo);

        Map<String, Object> sanitizedCycle = LogRedactor.redactMetadata(cyclicMap);
        assertThat(sanitizedCycle.get("self")).isEqualTo("[CYCLIC_REF]");
        assertThat(sanitizedCycle.get("list")).isEqualTo(List.of("[CYCLIC_REF]"));
        assertThat(sanitizedCycle.get("custom").toString())
                .startsWith("[UNSUPPORTED_TYPE:")
                .doesNotContain("LEAKED_SECRET");

        Map<String, Object> deep = new HashMap<>();
        Map<String, Object> cursor = deep;
        for (int i = 0; i < LogRedactor.MAX_METADATA_DEPTH + 3; i++) {
            Map<String, Object> next = new HashMap<>();
            cursor.put("child", next);
            cursor = next;
        }
        Map<String, Object> sanitizedDeep = LogRedactor.redactMetadata(deep);
        assertThat(sanitizedDeep).isNotNull();
    }
}
