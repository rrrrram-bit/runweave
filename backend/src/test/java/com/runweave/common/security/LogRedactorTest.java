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

    @Test
    void redactsHyphenatedCamelCaseSignatureBasicAndQuerySecretsWithoutFalsePositives() {
        String url = "https://user:urlpass@hooks.example.com/events?mode=live&api-key=k-1&sig=s-2&auth-token=t-3";
        String redactedUrl = LogRedactor.redact(url);
        assertThat(redactedUrl)
                .doesNotContain("urlpass")
                .doesNotContain("k-1")
                .doesNotContain("s-2")
                .doesNotContain("t-3")
                .contains("mode=live")
                .contains("api-key=[REDACTED]")
                .contains("sig=[REDACTED]")
                .contains("auth-token=[REDACTED]");

        assertThat(LogRedactor.redact("Header Basic dXNlcjpwYXNz and Basic validation failed"))
                .doesNotContain("dXNlcjpwYXNz")
                .contains("Basic [REDACTED]")
                .contains("Basic validation failed");

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("X-Auth", "raw-auth-secret");
        payload.put("X-Webhook-Signature", "hmac-sha256-deadbeef");
        payload.put("X-My-Api-Key", "custom-api-key-val");
        payload.put("accessToken", "camel-access-token");
        payload.put("author", "Alice");
        payload.put("event", "order.created");
        payload.put("nested", List.of(Map.of("clientSecret", "cs-1"), "Bearer arr-jwt"));

        Map<String, Object> sanitized = LogRedactor.redactMetadata(payload);
        assertThat(sanitized.get("X-Auth")).isEqualTo("[REDACTED]");
        assertThat(sanitized.get("X-Webhook-Signature")).isEqualTo("[REDACTED]");
        assertThat(sanitized.get("X-My-Api-Key")).isEqualTo("[REDACTED]");
        assertThat(sanitized.get("accessToken")).isEqualTo("[REDACTED]");
        assertThat(sanitized.get("author")).isEqualTo("Alice");
        assertThat(sanitized.get("event")).isEqualTo("order.created");

        @SuppressWarnings("unchecked")
        List<Object> nested = (List<Object>) sanitized.get("nested");
        assertThat(nested.get(0)).isEqualTo(Map.of("clientSecret", "[REDACTED]"));
        assertThat(nested.get(1)).isEqualTo("Bearer [REDACTED]");
    }

    @Test
    void redactsPrefixedQueryParamsJsonAndFormStringsAndConnectionUrlsWithoutFalsePositives() {
        String rawUrl = "https://hooks.example.com/ingest?mode=fast&webhook_secret=ws-1&bot_token=bt-2"
                + "&signing_secret=ss-3&access_key=ak-4&webhook_key=wk-5&auth_key=ak2-6"
                + "&encryption_key=ek-7&stripe_signature=st-8&public_key=pk_live_safe&idempotency_key=req-99";
        String redactedUrl = LogRedactor.redact(rawUrl);

        assertThat(redactedUrl)
                .doesNotContain("ws-1", "bt-2", "ss-3", "ak-4", "wk-5", "ak2-6", "ek-7", "st-8")
                .contains("mode=fast")
                .contains("public_key=pk_live_safe")
                .contains("idempotency_key=req-99")
                .contains("webhook_secret=[REDACTED]")
                .contains("bot_token=[REDACTED]")
                .contains("signing_secret=[REDACTED]")
                .contains("access_key=[REDACTED]")
                .contains("webhook_key=[REDACTED]")
                .contains("auth_key=[REDACTED]")
                .contains("encryption_key=[REDACTED]")
                .contains("stripe_signature=[REDACTED]");

        String formEncoded = "grant_type=client_credentials&webhook_secret=form-sec-1&mode=fast&bot_token=form-tok-2";
        assertThat(LogRedactor.redact(formEncoded))
                .doesNotContain("form-sec-1", "form-tok-2")
                .contains("grant_type=client_credentials")
                .contains("webhook_secret=[REDACTED]&mode=fast&bot_token=[REDACTED]");

        String jsonString = "{\"bot_token\":\"bt-json\",\"webhook_secret\":12345,"
                + "\"author\":\"alice\",\"tokenCount\":42,\"publicKey\":\"pk_1\"}";
        assertThat(LogRedactor.redact(jsonString))
                .doesNotContain("bt-json", "12345")
                .contains("\"bot_token\":\"[REDACTED]\"")
                .contains("\"webhook_secret\":[REDACTED]")
                .contains("\"author\":\"alice\"")
                .contains("\"tokenCount\":42")
                .contains("\"publicKey\":\"pk_1\"");

        assertThat(LogRedactor.redact("postgresql://sync:db-secret@db.internal:5432/prod"))
                .doesNotContain("db-secret")
                .isEqualTo("postgresql://sync:[REDACTED]@db.internal:5432/prod");

        Map<String, Object> harmless = new LinkedHashMap<>();
        harmless.put("author", "bob");
        harmless.put("keyword", "java");
        harmless.put("publicKey", "pk_123");
        harmless.put("idempotencyKey", "idem-1");
        harmless.put("storageKey", "j1/e1/s1/file.pdf");
        harmless.put("tokenCount", 12);
        harmless.put("source", "crm");
        harmless.put("destination", "warehouse");
        assertThat(LogRedactor.redactMetadata(harmless)).containsExactlyEntriesOf(harmless);
    }
}
