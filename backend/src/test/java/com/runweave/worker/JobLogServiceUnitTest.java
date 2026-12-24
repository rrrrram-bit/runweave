package com.runweave.worker;

import com.runweave.common.domain.LogLevel;
import com.runweave.job.JobLog;
import com.runweave.job.JobLogRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JobLogServiceUnitTest {

    private JobLogRepository jobLogRepository;
    private PlatformTransactionManager transactionManager;
    private JobLogService jobLogService;

    @BeforeEach
    void setUp() {
        jobLogRepository = mock(JobLogRepository.class);
        transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));
        when(jobLogRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(jobLogRepository.saveAll(anyList())).thenAnswer(inv -> inv.getArgument(0));
        jobLogService = new JobLogService(jobLogRepository, transactionManager);
    }

    @Test
    void batchesNormalLifecycleLogsIntoSingleTransactionWithOrderAndRedactionPreserved() {
        UUID executionId = UUID.randomUUID();
        try (var ignored = jobLogService.openExecutionLogBatch(executionId)) {
            jobLogService.infoBestEffort(executionId, "Starting attempt Authorization: Bearer tok1", Map.of("secret", "v1"));
            jobLogService.debugBestEffort(executionId, "Step 1 password=rawpass", Map.of("token", "tok2", "count", 5));
            jobLogService.infoBestEffort(executionId, "Completed attempt", Map.of("outcome", "COMPLETED"));

            verify(transactionManager, never()).getTransaction(any());
            verify(jobLogRepository, never()).save(any());
            verify(jobLogRepository, never()).saveAll(anyList());
        }

        verify(transactionManager, times(1)).getTransaction(any());
        verify(transactionManager, times(1)).commit(any());
        verify(jobLogRepository, never()).save(any());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<JobLog>> batchCaptor = ArgumentCaptor.forClass(List.class);
        verify(jobLogRepository, times(1)).saveAll(batchCaptor.capture());

        List<JobLog> saved = batchCaptor.getValue();
        assertThat(saved).hasSize(3);
        assertThat(saved.get(0).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(saved.get(0).getMessage()).doesNotContain("tok1").contains("[REDACTED]");
        assertThat(saved.get(0).getMetadata()).containsEntry("secret", "[REDACTED]");
        assertThat(saved.get(1).getLevel()).isEqualTo(LogLevel.DEBUG);
        assertThat(saved.get(1).getMessage()).doesNotContain("rawpass").contains("[REDACTED]");
        assertThat(saved.get(1).getMetadata()).containsEntry("token", "[REDACTED]").containsEntry("count", 5);
        assertThat(saved.get(2).getLevel()).isEqualTo(LogLevel.INFO);
        assertThat(saved.get(2).getMessage()).isEqualTo("Completed attempt");
    }

    @Test
    void warnOrErrorFlushesBufferedLogsImmediatelyInChronologicalOrder() {
        UUID executionId = UUID.randomUUID();
        try (var ignored = jobLogService.openExecutionLogBatch(executionId)) {
            jobLogService.infoBestEffort(executionId, "Buffered info 1", null);
            jobLogService.errorBestEffort(executionId, "Immediate failure password=bad", Map.of("apiKey", "raw"));

            // Already committed before scope closes so failures are immediately visible
            verify(transactionManager, times(1)).commit(any());
            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<JobLog>> batchCaptor = ArgumentCaptor.forClass(List.class);
            verify(jobLogRepository, times(1)).saveAll(batchCaptor.capture());
            List<JobLog> flushed = batchCaptor.getValue();
            assertThat(flushed).hasSize(2);
            assertThat(flushed.get(0).getMessage()).isEqualTo("Buffered info 1");
            assertThat(flushed.get(1).getLevel()).isEqualTo(LogLevel.ERROR);
            assertThat(flushed.get(1).getMessage()).doesNotContain("bad").contains("[REDACTED]");
            assertThat(flushed.get(1).getMetadata()).containsEntry("apiKey", "[REDACTED]");
        }

        // Scope close performs no duplicate transaction when buffer is already drained
        verify(transactionManager, times(1)).commit(any());
    }

    @Test
    void flushesAutomaticallyAtBufferLimitAndPersistsImmediatelyForUnscopedOrOtherExecutions() {
        UUID exec1 = UUID.randomUUID();
        UUID exec2 = UUID.randomUUID();

        // Unscoped call persists immediately
        jobLogService.infoBestEffort(exec1, "Unscoped message", null);
        verify(jobLogRepository, times(1)).save(any());
        verify(transactionManager, times(1)).commit(any());

        try (var ignored = jobLogService.openExecutionLogBatch(exec1)) {
            // Different executionId bypasses exec1 buffer cleanly
            jobLogService.infoBestEffort(exec2, "Other execution message", null);
            verify(jobLogRepository, times(2)).save(any());

            for (int i = 0; i < JobLogService.MAX_BUFFERED_ENTRIES; i++) {
                jobLogService.logBestEffort(exec1, LogLevel.INFO, "Entry " + i, null, Instant.now());
            }
            verify(jobLogRepository, times(1)).saveAll(anyList());
        }

        // Scope close does not emit an empty flush
        verify(jobLogRepository, times(1)).saveAll(anyList());
    }

    @Test
    void strictLogInsideBatchFlushesBufferedEntriesTogetherAndBestEffortFlushSwallowsDbErrors() {
        UUID executionId = UUID.randomUUID();
        try (var ignored = jobLogService.openExecutionLogBatch(executionId)) {
            jobLogService.infoBestEffort(executionId, "Buffered before strict", null);
            jobLogService.info(executionId, "Strict entry");
            verify(jobLogRepository, times(1)).saveAll(anyList());
        }

        when(jobLogRepository.saveAll(anyList())).thenThrow(new DataAccessResourceFailureException("DB down"));
        try (var ignored = jobLogService.openExecutionLogBatch(executionId)) {
            jobLogService.infoBestEffort(executionId, "Swallowed on close", null);
        }
    }
}
