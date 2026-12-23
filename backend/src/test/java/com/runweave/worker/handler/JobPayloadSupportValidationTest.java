package com.runweave.worker.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.common.domain.JobType;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.security.SsrfValidator;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class JobPayloadSupportValidationTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void acceptsValidPayloadsUpToMaxDepthAndMaxSize() {
        Map<String, Object> depth32 = nestedMap(32);
        Map<String, Object> validated = JobPayloadSupport.validateSubmissionPayload(depth32, objectMapper);
        assertThat(validated).containsKey("child");

        // Just under MAX_PAYLOAD_BYTES succeeds
        int paddingSize = JobPayloadSupport.MAX_PAYLOAD_BYTES - 64;
        Map<String, Object> nearMax = Map.of("source", "crm", "blob", "a".repeat(paddingSize));
        Map<String, Object> validatedLarge = JobPayloadSupport.validateSubmissionPayload(nearMax, objectMapper);
        assertThat(validatedLarge).containsEntry("source", "crm");
    }

    @Test
    void rejectsPayloadExceedingMaxDepthOrMaxByteSizeWithBadRequest() {
        Map<String, Object> tooDeep = nestedMap(JobPayloadSupport.MAX_NESTING_DEPTH + 2);
        assertThatThrownBy(() -> JobPayloadSupport.validateSubmissionPayload(tooDeep, objectMapper))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("maximum nesting depth of 32");

        Map<String, Object> oversized = Map.of("blob", "a".repeat(JobPayloadSupport.MAX_PAYLOAD_BYTES));
        assertThatThrownBy(() -> JobPayloadSupport.validateSubmissionPayload(oversized, objectMapper))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("maximum allowed size");
    }

    @Test
    void rejectsNonStringOrMissingWebhookUrlBeforeSsrfResolution() {
        SsrfValidator ssrfValidator = mock(SsrfValidator.class);

        assertThatThrownBy(() -> JobPayloadSupport.validateJobTypePayload(
                JobType.HTTP_WEBHOOK, Map.of("url", 12345), ssrfValidator))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("'url'");

        assertThatThrownBy(() -> JobPayloadSupport.validateJobTypePayload(
                JobType.HTTP_WEBHOOK, Map.of(), ssrfValidator))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("'url'");
    }

    private static Map<String, Object> nestedMap(int levels) {
        Map<String, Object> leaf = new LinkedHashMap<>();
        leaf.put("leaf", "ok");
        Map<String, Object> current = leaf;
        for (int i = 1; i < levels; i++) {
            Map<String, Object> parent = new LinkedHashMap<>();
            parent.put("child", current);
            current = parent;
        }
        return current;
    }
}
