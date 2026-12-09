package com.runweave.worker.handler.webhook;

import com.fasterxml.jackson.core.JsonEncoding;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.worker.handler.InvalidJobPayloadException;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Streams JSON or UTF-8 string webhook request bodies into a hard-bounded
 * buffer,
 * aborting immediately before exceeding {@code maxBytes}.
 */
public final class BoundedJsonRequestSerializer {

    static final int MAX_NESTING_DEPTH = 32;

    private static final JsonFactory CONTROLLED_JSON_FACTORY = JsonFactory.builder().build();

    public BoundedJsonRequestSerializer(ObjectMapper objectMapper) {
        Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    public byte[] serializeJson(Object value, int maxBytes) {
        if (maxBytes < 1) {
            throw new IllegalArgumentException("maxBytes must be >= 1");
        }
        BoundedByteArrayOutputStream out = new BoundedByteArrayOutputStream(maxBytes);
        try (JsonGenerator generator = CONTROLLED_JSON_FACTORY.createGenerator(out, JsonEncoding.UTF8)) {
            writeJsonValue(generator, value, 0, new IdentityHashMap<>());
            generator.flush();
            return out.toByteArray();
        } catch (InvalidJobPayloadException ex) {
            throw ex;
        } catch (JsonProcessingException ex) {
            throw new InvalidJobPayloadException("Webhook JSON body could not be serialized", ex);
        } catch (IOException ex) {
            throw new InvalidJobPayloadException("Webhook body serialization failed", ex);
        }
    }

    private static void writeJsonValue(
            JsonGenerator generator,
            Object value,
            int depth,
            IdentityHashMap<Object, Boolean> visiting) throws IOException {
        if (value == null) {
            generator.writeNull();
            return;
        }
        if (value instanceof Boolean b) {
            generator.writeBoolean(b);
            return;
        }
        if (value instanceof String str) {
            validateUtf16(str, "Webhook JSON string value");
            generator.writeString(str);
            return;
        }
        if (value instanceof Byte b) {
            generator.writeNumber(b.shortValue());
            return;
        }
        if (value instanceof Short s) {
            generator.writeNumber(s);
            return;
        }
        if (value instanceof Integer i) {
            generator.writeNumber(i);
            return;
        }
        if (value instanceof Long l) {
            generator.writeNumber(l);
            return;
        }
        if (value instanceof BigInteger bi) {
            generator.writeNumber(bi);
            return;
        }
        if (value instanceof BigDecimal bd) {
            generator.writeNumber(bd);
            return;
        }
        if (value instanceof Double d) {
            if (!Double.isFinite(d)) {
                throw new InvalidJobPayloadException("Webhook JSON body must not contain non-finite numbers");
            }
            generator.writeNumber(d);
            return;
        }
        if (value instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new InvalidJobPayloadException("Webhook JSON body must not contain non-finite numbers");
            }
            generator.writeNumber(f);
            return;
        }
        if (depth >= MAX_NESTING_DEPTH) {
            throw new InvalidJobPayloadException(
                    "Webhook JSON body exceeds maximum nesting depth of " + MAX_NESTING_DEPTH);
        }
        if (value instanceof Map<?, ?> map) {
            if (visiting.put(map, Boolean.TRUE) != null) {
                throw new InvalidJobPayloadException("Webhook JSON body must not contain cyclic references");
            }
            try {
                generator.writeStartObject();
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    if (!(entry.getKey() instanceof String key)) {
                        throw new InvalidJobPayloadException("Webhook JSON object keys must be strings");
                    }
                    validateUtf16(key, "Webhook JSON object key");
                    generator.writeFieldName(key);
                    writeJsonValue(generator, entry.getValue(), depth + 1, visiting);
                }
                generator.writeEndObject();
            } finally {
                visiting.remove(map);
            }
            return;
        }
        if (value instanceof List<?> list) {
            if (visiting.put(list, Boolean.TRUE) != null) {
                throw new InvalidJobPayloadException("Webhook JSON body must not contain cyclic references");
            }
            try {
                generator.writeStartArray();
                for (Object item : list) {
                    writeJsonValue(generator, item, depth + 1, visiting);
                }
                generator.writeEndArray();
            } finally {
                visiting.remove(list);
            }
            return;
        }
        throw new InvalidJobPayloadException(
                "Webhook JSON body contains unsupported value type: " + value.getClass().getSimpleName());
    }

    private static void validateUtf16(String value, String context) {
        int len = value.length();
        for (int i = 0; i < len; i++) {
            char c = value.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (i + 1 >= len || !Character.isLowSurrogate(value.charAt(i + 1))) {
                    throw new InvalidJobPayloadException(context + " contains invalid UTF-16 sequence");
                }
                i++;
            } else if (Character.isLowSurrogate(c)) {
                throw new InvalidJobPayloadException(context + " contains invalid UTF-16 sequence");
            }
        }
    }

    public byte[] serializeUtf8String(String value, int maxBytes) {
        Objects.requireNonNull(value, "value must not be null");
        if (maxBytes < 1) {
            throw new IllegalArgumentException("maxBytes must be >= 1");
        }
        // Fast lower-bound rejection before encoding
        if (value.length() > maxBytes) {
            throw new InvalidJobPayloadException(
                    "Webhook request body exceeds maximum size of " + maxBytes + " bytes");
        }
        CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        CharBuffer in = CharBuffer.wrap(value);
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(value.length(), maxBytes));
        byte[] chunk = new byte[Math.min(4096, maxBytes)];
        ByteBuffer outBuf = ByteBuffer.wrap(chunk);

        try {
            while (in.hasRemaining()) {
                outBuf.clear();
                var result = encoder.encode(in, outBuf, true);
                int written = outBuf.position();
                if (out.size() + written > maxBytes) {
                    throw new InvalidJobPayloadException(
                            "Webhook request body exceeds maximum size of " + maxBytes + " bytes");
                }
                out.write(chunk, 0, written);
                if (result.isError()) {
                    result.throwException();
                }
            }
            outBuf.clear();
            var flushResult = encoder.flush(outBuf);
            int flushed = outBuf.position();
            if (out.size() + flushed > maxBytes) {
                throw new InvalidJobPayloadException(
                        "Webhook request body exceeds maximum size of " + maxBytes + " bytes");
            }
            if (flushed > 0) {
                out.write(chunk, 0, flushed);
            }
            if (flushResult.isError()) {
                flushResult.throwException();
            }
            return out.toByteArray();
        } catch (CharacterCodingException ex) {
            throw new InvalidJobPayloadException("Webhook string body contains invalid UTF-16 sequence", ex);
        }
    }

    private static final class BoundedByteArrayOutputStream extends OutputStream {
        private final int maxBytes;
        private final ByteArrayOutputStream delegate;
        private int count;

        BoundedByteArrayOutputStream(int maxBytes) {
            this.maxBytes = maxBytes;
            this.delegate = new ByteArrayOutputStream(Math.min(4096, maxBytes));
        }

        @Override
        public void write(int b) {
            if (count + 1 > maxBytes) {
                throw new InvalidJobPayloadException(
                        "Webhook request body exceeds maximum size of " + maxBytes + " bytes");
            }
            delegate.write(b);
            count++;
        }

        @Override
        public void write(byte[] b, int off, int len) {
            if (len < 0 || off < 0 || off + len > b.length) {
                throw new IndexOutOfBoundsException();
            }
            if (len > maxBytes - count) {
                throw new InvalidJobPayloadException(
                        "Webhook request body exceeds maximum size of " + maxBytes + " bytes");
            }
            delegate.write(b, off, len);
            count += len;
        }

        byte[] toByteArray() {
            return delegate.toByteArray();
        }
    }
}
