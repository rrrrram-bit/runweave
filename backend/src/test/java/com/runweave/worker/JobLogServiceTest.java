package com.runweave.worker;

import com.runweave.common.domain.LogLevel;
import com.runweave.job.JobLog;
import com.runweave.job.JobLogRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class JobLogServiceTest {

    private JobLogRepository jobLogRepository;
    private PlatformTransactionManager transactionManager;
    private JobLogService jobLogService;

    @BeforeEach
    void setUp() {
        jobLogRepository = mock(JobLogRepository.class);
        transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));
        jobLogService = new JobLogService(jobLogRepository, transactionManager);
    }

    @Test
    void logBestEffortSwallowsDataAccessExceptionAndReturnsNull() {
        when(jobLogRepository.save(any(JobLog.class)))
                .thenThrow(new DataAccessResourceFailureException("DB connection lost"));

        JobLog result = jobLogService.logBestEffort(
                UUID.randomUUID(),
                LogLevel.INFO,
                "Progress update with token=secret123",
                Map.of("password", "hunter2"),
                Instant.now()
        );

        assertThat(result).isNull();
    }

    @Test
    void logBestEffortDoesNotSwallowProgrammingErrors() {
        assertThatThrownBy(() -> jobLogService.logBestEffort(
                null, LogLevel.INFO, "msg", Map.of(), Instant.now()))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(() -> jobLogService.logBestEffort(
                UUID.randomUUID(), LogLevel.INFO, "  ", Map.of(), Instant.now()))
                .isInstanceOf(IllegalArgumentException.class);

        when(jobLogRepository.save(any(JobLog.class)))
                .thenThrow(new IllegalStateException("Unexpected bug"));

        assertThatThrownBy(() -> jobLogService.logBestEffort(
                UUID.randomUUID(), LogLevel.INFO, "valid msg", Map.of(), Instant.now()))
                .isInstanceOf(IllegalStateException.class);
    }
}

