package com.runweave.worker.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.domain.JobType;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.security.SsrfValidator;
import com.runweave.worker.handler.report.ReportPayloadParser;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Shared package-private helpers for deep-freezing payload/result maps and validating handler payloads.
 */
public final class JobPayloadSupport {

    public static final int MAX_NESTING_DEPTH = 32;
    public static final int MAX_PAYLOAD_BYTES = 524_288;

    private JobPayloadSupport() {
    }

    public static Map<String, Object> validateSubmissionPayload(Map<String, Object> payload, ObjectMapper mapper) {
        return validateSubmissionPayload(payload, mapper, MAX_PAYLOAD_BYTES);
    }

    public static Map<String, Object> validateSubmissionPayload(
            Map<String, Object> payload, ObjectMapper mapper, int maxBytes) {
        if (payload == null || payload.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> frozen;
        try {
            frozen = deepFreezeMap(payload, "payload");
            rejectNullBytes(frozen, "payload");
        } catch (IllegalArgumentException ex) {
            throw new BadRequestException("invalid-payload", ex.getMessage());
        }

        if (mapper != null) {
            BoundedByteCounter counter = new BoundedByteCounter(maxBytes);
            try {
                mapper.writeValue(counter, frozen);
            } catch (PayloadSizeExceededException ex) {
                throw new BadRequestException(
                        "invalid-payload",
                        "Payload exceeds maximum allowed size of " + maxBytes + " bytes"
                );
            } catch (IOException ex) {
                throw new BadRequestException("invalid-payload", "Payload could not be serialized cleanly");
            }
        }
        return frozen;
    }

    public static void validateJobTypePayload(JobType jobType, Map<String, Object> payload, SsrfValidator ssrfValidator) {
        if (jobType == JobType.HTTP_WEBHOOK) {
            Object urlObj = payload != null ? payload.get("url") : null;
            if (!(urlObj instanceof String rawUrl) || rawUrl.isBlank()) {
                throw new BadRequestException("invalid-payload", "Payload field 'url' must be a non-blank string");
            }
            ssrfValidator.validateAndResolve(rawUrl);
        } else if (jobType == JobType.REPORT_GENERATION) {
            try {
                ReportPayloadParser.validatePayload(payload);
            } catch (InvalidJobPayloadException ex) {
                throw new BadRequestException("invalid-payload", ex.getMessage());
            }
        }
    }

    private static final class PayloadSizeExceededException extends IOException {
    }

    private static final class BoundedByteCounter extends OutputStream {
        private final int maxBytes;
        private int count;

        private BoundedByteCounter(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public void write(int b) throws IOException {
            incrementAndCheck(1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (len > 0) {
                incrementAndCheck(len);
            }
        }

        private void incrementAndCheck(int delta) throws IOException {
            count += delta;
            if (count > maxBytes) {
                throw new PayloadSizeExceededException();
            }
        }
    }

    public static Map<String, Object> deepFreezeMap(Map<String, Object> source, String fieldName) {
        if (source == null || source.isEmpty()) {
            return Map.of();
        }
        IdentityHashMap<Object, Boolean> visiting = new IdentityHashMap<>();
        return freezeMap(source, fieldName, 0, visiting);
    }

    private static void rejectNullBytes(Object value, String fieldName) {
        if (value instanceof String str) {
            if (str.indexOf('\0') >= 0) {
                throw new IllegalArgumentException(fieldName + " must not contain null bytes");
            }
            return;
        }
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() instanceof String key && key.indexOf('\0') >= 0) {
                    throw new IllegalArgumentException(fieldName + " key must not contain null bytes");
                }
                rejectNullBytes(entry.getValue(), fieldName);
            }
            return;
        }
        if (value instanceof Collection<?> items) {
            for (Object item : items) {
                rejectNullBytes(item, fieldName);
            }
        }
    }

    private static Map<String, Object> freezeMap(
            Map<?, ?> source,
            String fieldName,
            int depth,
            IdentityHashMap<Object, Boolean> visiting
    ) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new IllegalArgumentException(
                    fieldName + " exceeds maximum nesting depth of " + MAX_NESTING_DEPTH);
        }
        if (visiting.put(source, Boolean.TRUE) != null) {
            throw new IllegalArgumentException("Cyclic reference detected in " + fieldName);
        }
        try {
            Map<String, Object> copy = new LinkedHashMap<>(source.size());
            for (Map.Entry<?, ?> entry : source.entrySet()) {
                if (!(entry.getKey() instanceof String key)) {
                    throw new IllegalArgumentException(
                            fieldName + " keys must be strings, got: "
                                    + (entry.getKey() == null ? "null" : entry.getKey().getClass().getName()));
                }
                copy.put(key, freezeValue(entry.getValue(), fieldName, depth + 1, visiting));
            }
            return Collections.unmodifiableMap(copy);
        } finally {
            visiting.remove(source);
        }
    }

    private static Object freezeValue(
            Object value,
            String fieldName,
            int depth,
            IdentityHashMap<Object, Boolean> visiting
    ) {
        if (value == null || isSupportedScalar(value)) {
            return value;
        }
        if (depth > MAX_NESTING_DEPTH) {
            throw new IllegalArgumentException(
                    fieldName + " exceeds maximum nesting depth of " + MAX_NESTING_DEPTH);
        }
        if (value instanceof Map<?, ?> map) {
            return freezeMap(map, fieldName, depth, visiting);
        }
        if (value instanceof List<?> list) {
            if (visiting.put(list, Boolean.TRUE) != null) {
                throw new IllegalArgumentException("Cyclic reference detected in " + fieldName);
            }
            try {
                List<Object> copy = new ArrayList<>(list.size());
                for (Object item : list) {
                    copy.add(freezeValue(item, fieldName, depth + 1, visiting));
                }
                return Collections.unmodifiableList(copy);
            } finally {
                visiting.remove(list);
            }
        }
        if (value instanceof Set<?> set) {
            if (visiting.put(set, Boolean.TRUE) != null) {
                throw new IllegalArgumentException("Cyclic reference detected in " + fieldName);
            }
            try {
                Set<Object> copy = new LinkedHashSet<>(set.size());
                for (Object item : set) {
                    copy.add(freezeValue(item, fieldName, depth + 1, visiting));
                }
                return Collections.unmodifiableSet(copy);
            } finally {
                visiting.remove(set);
            }
        }
        throw new IllegalArgumentException(
                "Unsupported mutable or non-scalar value type in " + fieldName + ": " + value.getClass().getName());
    }

    private static boolean isSupportedScalar(Object value) {
        return value instanceof String
                || value instanceof Boolean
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

    static String requireNonBlankString(Map<String, Object> payload, String key) {
        Object raw = payload.get(key);
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field '" + key + "' must be a non-blank string");
        }
        return str.trim();
    }

    static String optionalString(Map<String, Object> payload, String key, String defaultValue) {
        Object raw = payload.get(key);
        if (raw == null) {
            return defaultValue;
        }
        if (!(raw instanceof String str) || str.isBlank()) {
            throw new InvalidJobPayloadException("Payload field '" + key + "' must be a non-blank string when provided");
        }
        return str.trim();
    }

    public static int optionalInt(Map<String, Object> payload, String key, int defaultValue, int min, int max) {
        Object raw = payload.get(key);
        if (raw == null) {
            return defaultValue;
        }
        int val = toExactInt(raw, key);
        if (val < min || val > max) {
            throw new InvalidJobPayloadException(
                    "Payload field '" + key + "' must be between " + min + " and " + max);
        }
        return val;
    }

    public static int toExactInt(Object raw, String key) {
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
        throw new InvalidJobPayloadException("Payload field '" + key + "' has unsupported numeric type: " + num.getClass().getName());
    }

    public static boolean optionalBoolean(Map<String, Object> payload, String key, boolean defaultValue) {
        Object raw = payload.get(key);
        if (raw == null) {
            return defaultValue;
        }
        if (!(raw instanceof Boolean b)) {
            throw new InvalidJobPayloadException("Payload field '" + key + "' must be a boolean");
        }
        return b;
    }

    static List<String> parseSections(Map<String, Object> payload, int defaultSections, int maxSections) {
        Object raw = payload.get("sections");
        if (raw == null) {
            List<String> defaults = new ArrayList<>(defaultSections);
            for (int i = 1; i <= defaultSections; i++) {
                defaults.add("section-" + i);
            }
            return Collections.unmodifiableList(defaults);
        }
        if (raw instanceof Number) {
            int count = toExactInt(raw, "sections");
            if (count < 1 || count > maxSections) {
                throw new InvalidJobPayloadException("Payload field 'sections' must be between 1 and " + maxSections);
            }
            List<String> generated = new ArrayList<>(count);
            for (int i = 1; i <= count; i++) {
                generated.add("section-" + i);
            }
            return Collections.unmodifiableList(generated);
        }
        if (raw instanceof List<?> list) {
            if (list.isEmpty() || list.size() > maxSections) {
                throw new InvalidJobPayloadException("Payload field 'sections' list must have 1 to " + maxSections + " items");
            }
            List<String> names = new ArrayList<>(list.size());
            for (Object item : list) {
                if (!(item instanceof String s) || s.isBlank()) {
                    throw new InvalidJobPayloadException("Every item in 'sections' must be a non-blank string");
                }
                names.add(s.trim());
            }
            return Collections.unmodifiableList(names);
        }
        throw new InvalidJobPayloadException("Payload field 'sections' must be an integer or list of strings");
    }
}

