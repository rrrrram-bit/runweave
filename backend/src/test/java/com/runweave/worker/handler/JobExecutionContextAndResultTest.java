package com.runweave.worker.handler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobExecutionContextAndResultTest {

    @Test
    void validatesRequiredContextArgumentsAndNullCollections() {
        UUID jobId = UUID.randomUUID();
        UUID execId = UUID.randomUUID();

        assertThatThrownBy(() -> new JobExecutionContext(null, execId, 1, Map.of()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new JobExecutionContext(jobId, null, 1, Map.of()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new JobExecutionContext(jobId, execId, 0, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);

        JobExecutionContext nullPayloadCtx = new JobExecutionContext(jobId, execId, 1, null);
        assertThat(nullPayloadCtx.payload()).isEmpty();

        JobExecutionResult nullSummaryResult = JobExecutionResult.success(null);
        assertThat(nullSummaryResult.success()).isTrue();
        assertThat(nullSummaryResult.resultSummary()).isEmpty();
    }

    @Test
    @SuppressWarnings("unchecked")
    void contextAndResultAreDeeplyImmutableAcrossMapsListsAndSets() {
        List<Object> innerList = new ArrayList<>();
        innerList.add("a");
        innerList.add(null);

        Set<Object> innerSet = new LinkedHashSet<>();
        innerSet.add("s1");

        Map<String, Object> nestedMap = new LinkedHashMap<>();
        nestedMap.put("list", innerList);
        nestedMap.put("set", innerSet);
        nestedMap.put("nullable", null);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("nested", nestedMap);

        JobExecutionContext context = new JobExecutionContext(UUID.randomUUID(), UUID.randomUUID(), 1, root);
        JobExecutionResult result = JobExecutionResult.success(root);

        // Mutate original inputs after construction
        innerList.add("mutated");
        innerSet.add("mutated-set");
        nestedMap.put("extra", "added");
        root.put("rootExtra", "added");

        assertThat(context.payload()).doesNotContainKey("rootExtra");
        Map<String, Object> ctxNested = (Map<String, Object>) context.payload().get("nested");
        assertThat(ctxNested).doesNotContainKey("extra").containsEntry("nullable", null);
        List<Object> ctxList = (List<Object>) ctxNested.get("list");
        assertThat(ctxList).containsExactly("a", null);
        Set<Object> ctxSet = (Set<Object>) ctxNested.get("set");
        assertThat(ctxSet).containsExactly("s1");

        // Mutate via returned accessors
        assertThatThrownBy(() -> context.payload().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> ctxNested.put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> ctxList.add("z"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> ctxSet.add("z"))
                .isInstanceOf(UnsupportedOperationException.class);

        Map<String, Object> resNested = (Map<String, Object>) result.resultSummary().get("nested");
        List<Object> resList = (List<Object>) resNested.get("list");
        assertThatThrownBy(() -> resList.add("z"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void rejectsCyclicExcessiveNestingAndUnsupportedMutableTypes() {
        Map<String, Object> cyclic = new HashMap<>();
        cyclic.put("self", cyclic);

        assertThatThrownBy(() -> new JobExecutionContext(UUID.randomUUID(), UUID.randomUUID(), 1, cyclic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cyclic");

        Map<String, Object> deep = new HashMap<>();
        Map<String, Object> cursor = deep;
        for (int i = 0; i < JobPayloadSupport.MAX_NESTING_DEPTH + 2; i++) {
            Map<String, Object> next = new HashMap<>();
            cursor.put("child", next);
            cursor = next;
        }
        assertThatThrownBy(() -> new JobExecutionContext(UUID.randomUUID(), UUID.randomUUID(), 1, deep))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nesting depth");

        Map<String, Object> mutableObj = Map.of("sb", new StringBuilder("mutable"));
        assertThatThrownBy(() -> new JobExecutionContext(UUID.randomUUID(), UUID.randomUUID(), 1, mutableObj))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported");
    }

    @Test
    void failureResultRedactsSecretsInErrorMessage() {
        JobExecutionResult failure = JobExecutionResult.failure(
                "Auth failed with Authorization: Bearer secret-jwt and password=hunter2");
        assertThat(failure.errorMessage())
                .doesNotContain("secret-jwt")
                .doesNotContain("hunter2")
                .contains("[REDACTED]");
    }
}

