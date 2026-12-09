package com.runweave.worker.handler.webhook;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.jsontype.BasicPolymorphicTypeValidator;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.runweave.common.security.ValidatedWebhookTarget;
import com.runweave.worker.handler.InvalidJobPayloadException;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookRequestAndSerializerTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final WebhookTransportOptions options = WebhookTransportOptions.defaults();
    private final BoundedJsonRequestSerializer serializer = new BoundedJsonRequestSerializer(objectMapper);
    private final WebhookPayloadParser parser = new WebhookPayloadParser(serializer, options);

    private static ValidatedWebhookTarget sampleTarget() throws Exception {
        return new ValidatedWebhookTarget(
                URI.create("https://hooks.example.com/events"),
                "hooks.example.com",
                443,
                List.of(InetAddress.getByName("93.184.216.34"))
        );
    }

    @Test
    void parsesAllowedMethodsDefaultsAndContentTypesAndRejectsBodiesOnGetDelete() throws Exception {
        ValidatedWebhookTarget target = sampleTarget();

        WebhookRequestSpec defaultPost = parser.parse(target, Map.of("body", Map.of("event", "job.done")));
        assertThat(defaultPost.method()).isEqualTo("POST");
        assertThat(defaultPost.contentType()).isEqualTo("application/json");
        assertThat(new String(defaultPost.body(), StandardCharsets.UTF_8)).isEqualTo("{\"event\":\"job.done\"}");
        assertThat(defaultPost.timeoutMs()).isEqualTo(options.defaultTimeoutMs());

        WebhookRequestSpec textPut = parser.parse(target, Map.of("method", "put", "body", "hello", "timeoutMs", 5000));
        assertThat(textPut.method()).isEqualTo("PUT");
        assertThat(textPut.contentType()).isEqualTo("text/plain; charset=UTF-8");
        assertThat(textPut.timeoutMs()).isEqualTo(5000);

        WebhookRequestSpec customCt = parser.parse(target, Map.of(
                "method", "PATCH",
                "headers", Map.of("Content-Type", "application/merge-patch+json"),
                "body", Map.of("a", 1)
        ));
        assertThat(customCt.contentType()).isEqualTo("application/merge-patch+json");

        assertThat(parser.parse(target, Map.of("method", "GET")).body()).isNull();
        assertThat(parser.parse(target, Map.of("method", "DELETE", "body", "")).body()).isNull();

        assertThatThrownBy(() -> parser.parse(target, Map.of("method", "TRACE")))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("method", "GET", "body", "non-empty")))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("method", "DELETE", "body", Map.of())))
                .isInstanceOf(InvalidJobPayloadException.class);
    }

    @Test
    void rejectsProhibitedHeadersCaseInsensitiveDuplicatesCrlfNulNonAsciiAndSizeLimits() throws Exception {
        ValidatedWebhookTarget target = sampleTarget();

        for (String prohibited : List.of(
                "Host", "Content-Length", "Transfer-Encoding", "Connection", "Keep-Alive",
                "Proxy-Authorization", "Proxy-Connection", "Proxy-Authenticate",
                "TE", "Trailer", "Upgrade", "Forwarded", "Expect", "X-Forwarded-For", "X-Forwarded-Proto")) {
            assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of(prohibited, "val"))))
                    .as("Expected rejection for prohibited header %s", prohibited)
                    .isInstanceOf(InvalidJobPayloadException.class);
        }

        // Case-insensitive duplicate rejection
        Map<String, String> dupHeaders = new LinkedHashMap<>();
        dupHeaders.put("X-Custom", "1");
        dupHeaders.put("x-custom", "2");
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", dupHeaders)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("Duplicate");

        // CRLF, NUL, non-ASCII, invalid token name
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of("X-Test", "abc\r\nInjected: 1"))))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of("X-Test", "abc\0"))))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of("X-Test", "caf\u00e9"))))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of("Bad Name", "val"))))
                .isInstanceOf(InvalidJobPayloadException.class);

        // Header count > 32
        Map<String, String> tooMany = new LinkedHashMap<>();
        for (int i = 0; i < 33; i++) {
            tooMany.put("X-H-" + i, "v");
        }
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", tooMany)))
                .isInstanceOf(InvalidJobPayloadException.class);

        // Total header wire bytes > 16384
        Map<String, String> tooLargeTotal = new LinkedHashMap<>();
        String val4000 = "a".repeat(4000);
        for (int i = 0; i < 5; i++) {
            tooLargeTotal.put("X-Big-" + i, val4000);
        }
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", tooLargeTotal)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("total wire size");
    }

    @Test
    void enforcesExactUtf8ByteLimitForStringsAndStreamingJson() throws Exception {
        ValidatedWebhookTarget target = sampleTarget();
        int maxBytes = WebhookTransportOptions.DEFAULT_MAX_REQUEST_BODY_BYTES; // 262144

        // Multi-byte UTF-8 character: 4 bytes per emoji, 65536 * 4 = 262144 bytes exactly
        String exactUtf8 = "\uD83D\uDE80".repeat(maxBytes / 4);
        WebhookRequestSpec exactSpec = parser.parse(target, Map.of("body", exactUtf8));
        assertThat(exactSpec.body()).hasSize(maxBytes);

        // 1 extra ASCII byte pushes it to 262145 -> rejected
        String overUtf8 = exactUtf8 + "a";
        assertThatThrownBy(() -> parser.parse(target, Map.of("body", overUtf8)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("exceeds maximum size");

        // JSON streaming boundary: {"d":"<chars>"} has 8 bytes of JSON wrapper
        int jsonWrapperBytes = "{\"d\":\"\"}".getBytes(StandardCharsets.UTF_8).length;
        String exactJsonVal = "x".repeat(maxBytes - jsonWrapperBytes);
        WebhookRequestSpec exactJsonSpec = parser.parse(target, Map.of("body", Map.of("d", exactJsonVal)));
        assertThat(exactJsonSpec.body()).hasSize(maxBytes);

        String overJsonVal = exactJsonVal + "y";
        assertThatThrownBy(() -> parser.parse(target, Map.of("body", Map.of("d", overJsonVal))))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("exceeds maximum size");
    }

    @Test
    void defensivelyCopiesBodyAndFreezesHeaders() throws Exception {
        ValidatedWebhookTarget target = sampleTarget();
        byte[] raw = "hello".getBytes(StandardCharsets.UTF_8);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Trace", "123");

        WebhookRequestSpec spec = new WebhookRequestSpec(target, "POST", headers, raw, "text/plain", 5000);
        raw[0] = 'X';
        headers.put("X-Mutated", "yes");

        assertThat(new String(spec.body(), StandardCharsets.UTF_8)).isEqualTo("hello");
        assertThat(spec.headers()).containsOnlyKeys("X-Trace");

        byte[] returned = spec.body();
        returned[0] = 'Z';
        assertThat(new String(spec.body(), StandardCharsets.UTF_8)).isEqualTo("hello");
        assertThatThrownBy(() -> spec.headers().put("X-Fail", "no"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void enforcesHeaderNameValueLengthBoundariesTotalWireBoundaryBlankContentTypeAndTimeouts() throws Exception {
        ValidatedWebhookTarget target = sampleTarget();

        // Header name length 128 accepted, 129 rejected
        String name128 = "X-" + "a".repeat(126);
        assertThat(parser.parse(target, Map.of("headers", Map.of(name128, "ok"))).headers())
                .containsKey(name128);
        String name129 = "X-" + "a".repeat(127);
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of(name129, "ok"))))
                .isInstanceOf(InvalidJobPayloadException.class);

        // Header value length 4096 accepted, 4097 rejected
        String val4096 = "v".repeat(4096);
        assertThat(parser.parse(target, Map.of("headers", Map.of("X-Val", val4096))).headers())
                .containsEntry("X-Val", val4096);
        String val4097 = "v".repeat(4097);
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of("X-Val", val4097))))
                .isInstanceOf(InvalidJobPayloadException.class);

        // Total wire-byte boundary: 16384 accepted, 16385 rejected
        // 4 headers * (8 name + 4084 value + 4 ": \r\n") = 4 * 4096 = 16384
        Map<String, String> exactWire = new LinkedHashMap<>();
        for (int i = 0; i < 4; i++) {
            exactWire.put("X-Hdr-0" + i, "w".repeat(4084));
        }
        assertThat(parser.parse(target, Map.of("headers", exactWire)).headers()).hasSize(4);

        Map<String, String> overWire = new LinkedHashMap<>(exactWire);
        overWire.put("X-One", ""); // +9 bytes -> 16393 > 16384
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", overWire)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("total wire size");

        // Blank Content-Type rejected
        assertThatThrownBy(() -> parser.parse(target, Map.of("headers", Map.of("Content-Type", "   "))))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("Content-Type");

        // Timeout bounds & non-integer values
        assertThat(parser.parse(target, Map.of("timeoutMs", 1_000)).timeoutMs()).isEqualTo(1_000);
        assertThat(parser.parse(target, Map.of("timeoutMs", 60_000)).timeoutMs()).isEqualTo(60_000);
        assertThatThrownBy(() -> parser.parse(target, Map.of("timeoutMs", 999)))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("timeoutMs", 60_001)))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("timeoutMs", "5000")))
                .isInstanceOf(InvalidJobPayloadException.class);
        assertThatThrownBy(() -> parser.parse(target, Map.of("timeoutMs", 1500.5)))
                .isInstanceOf(InvalidJobPayloadException.class);
    }

    @Test
    void enforcesStrictJsonValuePolicyUnicodeValidationAndSafeErrors() throws Exception {
        ValidatedWebhookTarget target = sampleTarget();

        // Supported JSON scalars and nested structures
        Map<String, Object> validJson = new LinkedHashMap<>();
        validJson.put("str", "hello-\uD83D\uDE80");
        validJson.put("bool", true);
        validJson.put("int", 42);
        validJson.put("long", 42L);
        validJson.put("bigInt", BigInteger.valueOf(123456789L));
        validJson.put("bigDec", new BigDecimal("12.34"));
        validJson.put("dbl", 3.14);
        validJson.put("flt", 1.5f);
        validJson.put("nil", null);
        validJson.put("arr", List.of(1, "two", Map.of("nested", false)));
        WebhookRequestSpec validSpec = parser.parse(target, Map.of("body", validJson));
        assertThat(objectMapper.readTree(validSpec.body()).get("str").asText()).isEqualTo("hello-\uD83D\uDE80");

        // Non-finite numbers rejected
        for (Object nonFinite : List.of(
                Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY)) {
            assertThatThrownBy(() -> parser.parse(target, Map.of("body", Map.of("n", nonFinite))))
                    .isInstanceOf(InvalidJobPayloadException.class)
                    .hasMessageContaining("non-finite");
        }

        // Unsupported types (UUID, Instant, Enum, Set, StringBuilder) rejected deterministically
        for (Object unsupported : List.of(
                UUID.randomUUID(), Instant.now(), Thread.State.RUNNABLE,
                Set.of("a"), new StringBuilder("x"))) {
            assertThatThrownBy(() -> parser.parse(target, Map.of("body", Map.of("v", unsupported))))
                    .isInstanceOf(InvalidJobPayloadException.class)
                    .hasMessageContaining("unsupported");
        }

        // Non-string map keys rejected
        Map<Object, Object> nonStringKeyMap = new HashMap<>();
        nonStringKeyMap.put(123, "val");
        assertThatThrownBy(() -> parser.parse(target, Map.of("body", nonStringKeyMap)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("keys must be strings");

        // Cyclic structures rejected
        Map<String, Object> cyclic = new HashMap<>();
        cyclic.put("self", cyclic);
        assertThatThrownBy(() -> parser.parse(target, Map.of("body", cyclic)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("cyclic");

        // Excessively deep nesting rejected
        List<Object> deep = new ArrayList<>();
        List<Object> cursor = deep;
        for (int i = 0; i < BoundedJsonRequestSerializer.MAX_NESTING_DEPTH + 1; i++) {
            List<Object> next = new ArrayList<>();
            cursor.add(next);
            cursor = next;
        }
        assertThatThrownBy(() -> parser.parse(target, Map.of("body", deep)))
                .isInstanceOf(InvalidJobPayloadException.class)
                .hasMessageContaining("nesting depth");

        // Unpaired high and low surrogates rejected in both String and JSON bodies without leaking secret
        String secretUnpairedHigh = "super-secret-token-\uD83D";
        String secretUnpairedLow = "super-secret-token-\uDE80";
        for (String badUtf16 : List.of(secretUnpairedHigh, secretUnpairedLow)) {
            assertThatThrownBy(() -> parser.parse(target, Map.of("body", badUtf16)))
                    .isInstanceOf(InvalidJobPayloadException.class)
                    .satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("super-secret-token"));
            assertThatThrownBy(() -> parser.parse(target, Map.of("body", Map.of("secret", badUtf16))))
                    .isInstanceOf(InvalidJobPayloadException.class)
                    .satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("super-secret-token"));
        }

        // Secret header value is never leaked in validation error messages
        assertThatThrownBy(() -> parser.parse(target, Map.of(
                "headers", Map.of("Authorization", "Bearer top-secret-value\n"))))
                .isInstanceOf(InvalidJobPayloadException.class)
                .satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("top-secret-value"));
    }

    @Test
    void ignoresCallerObjectMapperConfigurationAndSupportsSharedAcyclicReferences() {
        // 1. WRITE_NUMBERS_AS_STRINGS enabled
        ObjectMapper numbersAsStringsMapper = new ObjectMapper()
                .enable(JsonWriteFeature.WRITE_NUMBERS_AS_STRINGS.mappedFeature());

        // 2. Default typing enabled
        ObjectMapper defaultTypingMapper = new ObjectMapper();
        defaultTypingMapper.activateDefaultTyping(
                BasicPolymorphicTypeValidator.builder().allowIfBaseType(Object.class).build(),
                ObjectMapper.DefaultTyping.EVERYTHING);

        // 3. Custom BigDecimal serializer + 4. Custom List and Map serializers
        ObjectMapper customSerializersMapper = new ObjectMapper();
        SimpleModule overrideModule = new SimpleModule();
        overrideModule.addSerializer(BigDecimal.class, new JsonSerializer<>() {
            @Override
            public void serialize(BigDecimal value, JsonGenerator gen, SerializerProvider serializers) throws IOException {
                gen.writeString("OVERRIDDEN_DECIMAL");
            }
        });
        overrideModule.addSerializer(List.class, new JsonSerializer<>() {
            @Override
            public void serialize(List value, JsonGenerator gen, SerializerProvider serializers) throws IOException {
                gen.writeString("OVERRIDDEN_LIST");
            }
        });
        overrideModule.addSerializer(Map.class, new JsonSerializer<>() {
            @Override
            public void serialize(Map value, JsonGenerator gen, SerializerProvider serializers) throws IOException {
                gen.writeString("OVERRIDDEN_MAP");
            }
        });
        customSerializersMapper.registerModule(overrideModule);

        Map<String, Object> sharedChild = new LinkedHashMap<>();
        sharedChild.put("id", 7);
        List<Object> sharedList = List.of("x", "y");

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("amount", new BigDecimal("19.95"));
        body.put("count", 42);
        body.put("byteVal", (byte) 3);
        body.put("shortVal", (short) 12);
        body.put("longVal", 99L);
        body.put("bigInt", BigInteger.valueOf(1234567890123L));
        body.put("floatVal", 1.5f);
        body.put("doubleVal", 2.25);
        body.put("flag", true);
        body.put("empty", null);
        // Shared acyclic references (DAG) must remain valid
        body.put("first", sharedChild);
        body.put("second", sharedChild);
        body.put("listA", sharedList);
        body.put("listB", sharedList);

        String expectedJson = "{\"amount\":19.95,\"count\":42,\"byteVal\":3,\"shortVal\":12,\"longVal\":99,"
                + "\"bigInt\":1234567890123,\"floatVal\":1.5,\"doubleVal\":2.25,\"flag\":true,\"empty\":null,"
                + "\"first\":{\"id\":7},\"second\":{\"id\":7},\"listA\":[\"x\",\"y\"],\"listB\":[\"x\",\"y\"]}";

        for (ObjectMapper mapper : List.of(
                objectMapper, numbersAsStringsMapper, defaultTypingMapper, customSerializersMapper)) {
            BoundedJsonRequestSerializer s = new BoundedJsonRequestSerializer(mapper);
            byte[] bytes = s.serializeJson(body, WebhookTransportOptions.DEFAULT_MAX_REQUEST_BODY_BYTES);
            assertThat(new String(bytes, StandardCharsets.UTF_8)).isEqualTo(expectedJson);
        }
    }
}
