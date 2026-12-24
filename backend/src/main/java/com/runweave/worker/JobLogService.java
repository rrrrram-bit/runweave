package com.runweave.worker;

import com.runweave.common.domain.LogLevel;
import com.runweave.common.security.LogRedactor;
import com.runweave.job.JobLog;
import com.runweave.job.JobLogRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Persists execution logs in short, independent transactions
 * ({@code PROPAGATION_REQUIRES_NEW})
 * after redacting sensitive values.
 *
 * <p>
 * Provides both strict {@code log(...)} methods (which propagate persistence
 * failures) and
 * {@code *BestEffort(...)} methods for handler progress logging (which catch
 * expected
 * {@link DataAccessException} / {@link TransactionException} failures and log a
 * sanitized SLF4J
 * warning without failing the enclosing job execution). Within an active
 * {@link ExecutionLogBatchScope}, normal {@code DEBUG}/{@code INFO} best-effort
 * lifecycle logs are redacted, buffered in order, and persisted in one batched
 * transaction, while {@code WARN}/{@code ERROR} and strict logs flush immediately.
 */
@Service
@Profile({ "worker", "all" })
public class JobLogService {

    private static final Logger log = LoggerFactory.getLogger(JobLogService.class);
    static final int MAX_BUFFERED_ENTRIES = 64;

    private final JobLogRepository jobLogRepository;
    private final TransactionTemplate txTemplate;
    private final ThreadLocal<ExecutionLogBuffer> activeBuffer = new ThreadLocal<>();

    public JobLogService(JobLogRepository jobLogRepository, PlatformTransactionManager transactionManager) {
        this.jobLogRepository = Objects.requireNonNull(jobLogRepository, "jobLogRepository must not be null");
        this.txTemplate = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
        this.txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public JobLog debug(UUID executionId, String message) {
        return log(executionId, LogLevel.DEBUG, message, null, Instant.now());
    }

    public JobLog debug(UUID executionId, String message, Map<String, Object> metadata) {
        return log(executionId, LogLevel.DEBUG, message, metadata, Instant.now());
    }

    public JobLog info(UUID executionId, String message) {
        return log(executionId, LogLevel.INFO, message, null, Instant.now());
    }

    public JobLog info(UUID executionId, String message, Map<String, Object> metadata) {
        return log(executionId, LogLevel.INFO, message, metadata, Instant.now());
    }

    public JobLog warn(UUID executionId, String message) {
        return log(executionId, LogLevel.WARN, message, null, Instant.now());
    }

    public JobLog warn(UUID executionId, String message, Map<String, Object> metadata) {
        return log(executionId, LogLevel.WARN, message, metadata, Instant.now());
    }

    public JobLog error(UUID executionId, String message) {
        return log(executionId, LogLevel.ERROR, message, null, Instant.now());
    }

    public JobLog error(UUID executionId, String message, Map<String, Object> metadata) {
        return log(executionId, LogLevel.ERROR, message, metadata, Instant.now());
    }

    public JobLog log(UUID executionId, LogLevel level, String message) {
        return log(executionId, level, message, null, Instant.now());
    }

    public JobLog log(UUID executionId, LogLevel level, String message, Map<String, Object> metadata) {
        return log(executionId, level, message, metadata, Instant.now());
    }

    public JobLog log(UUID executionId, LogLevel level, String message, Map<String, Object> metadata,
            Instant loggedAt) {
        JobLog entry = buildRedactedEntry(executionId, level, message, metadata, loggedAt);
        ExecutionLogBuffer buffer = activeBuffer.get();
        if (buffer != null && executionId.equals(buffer.executionId()) && !buffer.entries().isEmpty()) {
            List<JobLog> batch = buffer.drainWith(entry);
            List<JobLog> saved = persistBatchStrict(batch);
            return saved.getLast();
        }

        return txTemplate.execute(status -> jobLogRepository.save(entry));
    }

    public JobLog debugBestEffort(UUID executionId, String message, Map<String, Object> metadata) {
        return logBestEffort(executionId, LogLevel.DEBUG, message, metadata, Instant.now());
    }

    public JobLog infoBestEffort(UUID executionId, String message, Map<String, Object> metadata) {
        return logBestEffort(executionId, LogLevel.INFO, message, metadata, Instant.now());
    }

    public JobLog warnBestEffort(UUID executionId, String message) {
        return logBestEffort(executionId, LogLevel.WARN, message, null, Instant.now());
    }

    public JobLog warnBestEffort(UUID executionId, String message, Map<String, Object> metadata) {
        return logBestEffort(executionId, LogLevel.WARN, message, metadata, Instant.now());
    }

    public JobLog errorBestEffort(UUID executionId, String message, Map<String, Object> metadata) {
        return logBestEffort(executionId, LogLevel.ERROR, message, metadata, Instant.now());
    }

    public JobLog logBestEffort(
            UUID executionId,
            LogLevel level,
            String message,
            Map<String, Object> metadata,
            Instant loggedAt) {
        JobLog entry = buildRedactedEntry(executionId, level, message, metadata, loggedAt);
        ExecutionLogBuffer buffer = activeBuffer.get();
        if (buffer != null && executionId.equals(buffer.executionId())) {
            boolean deferNormalLifecycleLog = (level == LogLevel.DEBUG || level == LogLevel.INFO);
            if (deferNormalLifecycleLog) {
                buffer.entries().add(entry);
                if (buffer.entries().size() >= MAX_BUFFERED_ENTRIES) {
                    flushBufferBestEffort(buffer);
                }
                return entry;
            }
            List<JobLog> batch = buffer.drainWith(entry);
            return persistBatchBestEffort(executionId, level, batch, true);
        }

        try {
            return txTemplate.execute(status -> jobLogRepository.save(entry));
        } catch (DataAccessException | TransactionException ex) {
            log.warn("Best-effort job log persistence failed for execution {} (level={}): {}",
                    executionId, level, ex.getClass().getSimpleName());
            return null;
        }
    }

    /**
     * Opens a thread-scoped log buffer for one execution so normal {@code DEBUG}/{@code INFO}
     * best-effort lifecycle logs are persisted in one batched transaction on close or when a
     * {@code WARN}/{@code ERROR}/strict entry forces immediate flush.
     */
    public ExecutionLogBatchScope openExecutionLogBatch(UUID executionId) {
        Objects.requireNonNull(executionId, "executionId must not be null");
        ExecutionLogBuffer previous = activeBuffer.get();
        ExecutionLogBuffer current = new ExecutionLogBuffer(executionId);
        activeBuffer.set(current);
        return () -> {
            try {
                if (!current.entries().isEmpty()) {
                    flushBufferBestEffort(current);
                }
            } finally {
                if (previous != null) {
                    activeBuffer.set(previous);
                } else {
                    activeBuffer.remove();
                }
            }
        };
    }

    private JobLog buildRedactedEntry(UUID executionId, LogLevel level, String message,
            Map<String, Object> metadata, Instant loggedAt) {
        Objects.requireNonNull(executionId, "executionId must not be null");
        Objects.requireNonNull(level, "level must not be null");
        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("message must not be blank");
        }

        String sanitizedMessage = LogRedactor.redact(message);
        Map<String, Object> sanitizedMetadata = LogRedactor.redactMetadata(metadata);
        Instant timestamp = loggedAt != null ? loggedAt : Instant.now();

        JobLog entry = new JobLog();
        entry.setExecutionId(executionId);
        entry.setLevel(level);
        entry.setMessage(sanitizedMessage);
        entry.setMetadata(sanitizedMetadata);
        entry.setLoggedAt(timestamp);
        return entry;
    }

    private void flushBufferBestEffort(ExecutionLogBuffer buffer) {
        List<JobLog> batch = buffer.drainAll();
        if (batch.isEmpty()) {
            return;
        }
        persistBatchBestEffort(buffer.executionId(), batch.getLast().getLevel(), batch, false);
    }

    private List<JobLog> persistBatchStrict(List<JobLog> batch) {
        return txTemplate.execute(status -> jobLogRepository.saveAll(batch));
    }

    private JobLog persistBatchBestEffort(UUID executionId, LogLevel level, List<JobLog> batch, boolean returnLast) {
        try {
            List<JobLog> saved = persistBatchStrict(batch);
            return returnLast && saved != null && !saved.isEmpty() ? saved.getLast() : null;
        } catch (DataAccessException | TransactionException ex) {
            log.warn("Best-effort job log persistence failed for execution {} (level={}, batchSize={}): {}",
                    executionId, level, batch.size(), ex.getClass().getSimpleName());
            return null;
        }
    }

    @FunctionalInterface
    public interface ExecutionLogBatchScope extends AutoCloseable {
        @Override
        void close();
    }

    private static final class ExecutionLogBuffer {
        private final UUID executionId;
        private final List<JobLog> entries = new ArrayList<>(8);

        private ExecutionLogBuffer(UUID executionId) {
            this.executionId = executionId;
        }

        UUID executionId() {
            return executionId;
        }

        List<JobLog> entries() {
            return entries;
        }

        List<JobLog> drainAll() {
            List<JobLog> copy = new ArrayList<>(entries);
            entries.clear();
            return copy;
        }

        List<JobLog> drainWith(JobLog trailing) {
            List<JobLog> copy = new ArrayList<>(entries.size() + 1);
            copy.addAll(entries);
            copy.add(trailing);
            entries.clear();
            return copy;
        }
    }
}
