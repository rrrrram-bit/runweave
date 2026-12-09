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
 * warning without failing the enclosing job execution).
 */
@Service
@Profile({ "worker", "all" })
public class JobLogService {

    private static final Logger log = LoggerFactory.getLogger(JobLogService.class);

    private final JobLogRepository jobLogRepository;
    private final TransactionTemplate txTemplate;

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
        Objects.requireNonNull(executionId, "executionId must not be null");
        Objects.requireNonNull(level, "level must not be null");
        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("message must not be blank");
        }

        String sanitizedMessage = LogRedactor.redact(message);
        Map<String, Object> sanitizedMetadata = LogRedactor.redactMetadata(metadata);
        Instant timestamp = loggedAt != null ? loggedAt : Instant.now();

        return txTemplate.execute(status -> {
            JobLog entry = new JobLog();
            entry.setExecutionId(executionId);
            entry.setLevel(level);
            entry.setMessage(sanitizedMessage);
            entry.setMetadata(sanitizedMetadata);
            entry.setLoggedAt(timestamp);
            return jobLogRepository.save(entry);
        });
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
        try {
            return log(executionId, level, message, metadata, loggedAt);
        } catch (DataAccessException | TransactionException ex) {
            log.warn("Best-effort job log persistence failed for execution {} (level={}): {}",
                    executionId, level, ex.getClass().getSimpleName());
            return null;
        }
    }
}
