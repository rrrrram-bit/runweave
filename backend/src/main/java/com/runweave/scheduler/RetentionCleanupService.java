package com.runweave.scheduler;

import com.runweave.auth.RefreshTokenRepository;
import com.runweave.common.config.DemoProperties;
import com.runweave.dlq.DeadLetterJobRepository;
import com.runweave.job.JobExecutionRepository;
import com.runweave.job.JobLogRepository;
import com.runweave.job.JobRepository;
import com.runweave.job.JobScheduleRepository;
import com.runweave.outbox.OutboxEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.IntSupplier;

@Service
@Profile({"scheduler", "all"})
public class RetentionCleanupService {

    private static final Logger log = LoggerFactory.getLogger(RetentionCleanupService.class);

    public static final String CATEGORY_OUTBOX = "outbox_events";
    public static final String CATEGORY_JOB_LOGS = "job_logs";
    public static final String CATEGORY_REFRESH_TOKENS = "refresh_tokens";
    public static final String CATEGORY_DEMO_DATA = "demo_data";

    private final OutboxEventRepository outboxEventRepository;
    private final JobLogRepository jobLogRepository;
    private final RefreshTokenRepository refreshTokenRepository;
    private final RetentionProperties properties;
    private final DemoProperties demoProperties;
    private final JobRepository jobRepository;
    private final JobExecutionRepository jobExecutionRepository;
    private final DeadLetterJobRepository deadLetterJobRepository;
    private final JobScheduleRepository jobScheduleRepository;
    private final TransactionTemplate requiresNewTxTemplate;
    private final MeterRegistry meterRegistry;

    @Autowired
    public RetentionCleanupService(OutboxEventRepository outboxEventRepository,
                                   JobLogRepository jobLogRepository,
                                   RefreshTokenRepository refreshTokenRepository,
                                   RetentionProperties properties,
                                   DemoProperties demoProperties,
                                   JobRepository jobRepository,
                                   JobExecutionRepository jobExecutionRepository,
                                   DeadLetterJobRepository deadLetterJobRepository,
                                   JobScheduleRepository jobScheduleRepository,
                                   PlatformTransactionManager transactionManager,
                                   MeterRegistry meterRegistry) {
        this.outboxEventRepository = Objects.requireNonNull(outboxEventRepository);
        this.jobLogRepository = Objects.requireNonNull(jobLogRepository);
        this.refreshTokenRepository = Objects.requireNonNull(refreshTokenRepository);
        this.properties = Objects.requireNonNull(properties);
        this.demoProperties = demoProperties != null ? demoProperties : DemoProperties.defaults();
        this.jobRepository = jobRepository;
        this.jobExecutionRepository = jobExecutionRepository;
        this.deadLetterJobRepository = deadLetterJobRepository;
        this.jobScheduleRepository = jobScheduleRepository;
        Objects.requireNonNull(transactionManager, "transactionManager must not be null");
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTxTemplate = template;
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
    }

    public RetentionCleanupService(OutboxEventRepository outboxEventRepository,
                                   JobLogRepository jobLogRepository,
                                   RefreshTokenRepository refreshTokenRepository,
                                   RetentionProperties properties,
                                   PlatformTransactionManager transactionManager,
                                   MeterRegistry meterRegistry) {
        this(outboxEventRepository, jobLogRepository, refreshTokenRepository,
                properties, DemoProperties.defaults(), null, null, null, null,
                transactionManager, meterRegistry);
    }

    public RetentionCleanupService(OutboxEventRepository outboxEventRepository,
                                   JobLogRepository jobLogRepository,
                                   RefreshTokenRepository refreshTokenRepository,
                                   RetentionProperties properties,
                                   PlatformTransactionManager transactionManager) {
        this(outboxEventRepository, jobLogRepository, refreshTokenRepository,
                properties, transactionManager, new SimpleMeterRegistry());
    }

    public RetentionCleanupSummary runCleanup() {
        return runCleanup(Instant.now());
    }

    public RetentionCleanupSummary runCleanup(Instant now) {
        Instant effectiveNow = now != null ? now : Instant.now();
        int batchSize = properties.batchSize();
        int maxBatches = properties.maxBatchesPerRun();

        int failedCategories = 0;

        Integer outboxDeleted = executeIsolatedCategory(CATEGORY_OUTBOX, () ->
                cleanupPublishedOutbox(effectiveNow, batchSize, maxBatches));
        if (outboxDeleted == null) {
            failedCategories++;
            outboxDeleted = 0;
        }

        Integer jobLogsDeleted = executeIsolatedCategory(CATEGORY_JOB_LOGS, () ->
                cleanupJobLogs(effectiveNow, batchSize, maxBatches));
        if (jobLogsDeleted == null) {
            failedCategories++;
            jobLogsDeleted = 0;
        }

        Integer refreshTokensDeleted = executeIsolatedCategory(CATEGORY_REFRESH_TOKENS, () ->
                cleanupExpiredRefreshTokens(effectiveNow, batchSize, maxBatches));
        if (refreshTokensDeleted == null) {
            failedCategories++;
            refreshTokensDeleted = 0;
        }

        int demoDataDeleted = 0;
        if (isDemoCleanupConfigured()) {
            Integer demoResult = executeIsolatedCategory(CATEGORY_DEMO_DATA, () ->
                    cleanupExpiredDemoData(effectiveNow, batchSize, maxBatches));
            if (demoResult == null) {
                failedCategories++;
            } else {
                demoDataDeleted = demoResult;
            }
        }

        return new RetentionCleanupSummary(
                outboxDeleted, jobLogsDeleted, refreshTokensDeleted, demoDataDeleted, failedCategories);
    }

    private boolean isDemoCleanupConfigured() {
        return jobRepository != null
                && jobExecutionRepository != null
                && deadLetterJobRepository != null
                && jobScheduleRepository != null;
    }

    private int cleanupExpiredDemoData(Instant now, int batchSize, int maxBatches) {
        Instant cutoff = now.minus(demoProperties.effectiveDataRetention());
        int deletedJobs = deleteInBoundedBatches(batchSize, maxBatches, () -> deleteExpiredDemoJobsBatch(cutoff, batchSize));
        int deletedSchedules = deleteInBoundedBatches(batchSize, maxBatches,
                () -> jobScheduleRepository.deleteExpiredDemoSchedulesBatch(cutoff, batchSize));
        return deletedJobs + deletedSchedules;
    }

    private int deleteExpiredDemoJobsBatch(Instant cutoff, int batchSize) {
        List<UUID> jobIds = jobRepository.findExpiredTerminalDemoJobIds(cutoff, batchSize);
        if (jobIds.isEmpty()) {
            return 0;
        }
        deadLetterJobRepository.deleteByJobIdInNative(jobIds);
        jobExecutionRepository.deleteByJobIdInNative(jobIds);
        return jobRepository.deleteByIdInNative(jobIds);
    }

    private int cleanupPublishedOutbox(Instant now, int batchSize, int maxBatches) {
        Instant cutoff = now.minus(properties.effectivePublishedOutboxRetention());
        return deleteInBoundedBatches(batchSize, maxBatches, () ->
                outboxEventRepository.deletePublishedBatchBefore(cutoff, batchSize));
    }

    private int cleanupJobLogs(Instant now, int batchSize, int maxBatches) {
        Instant cutoff = now.minus(properties.effectiveJobLogRetention());
        return deleteInBoundedBatches(batchSize, maxBatches, () ->
                jobLogRepository.deleteLogsBatchBeforeExcludingRunning(cutoff, batchSize));
    }

    private int cleanupExpiredRefreshTokens(Instant now, int batchSize, int maxBatches) {
        Instant cutoff = now.minus(properties.effectiveExpiredRefreshTokenRetention());
        return deleteInBoundedBatches(batchSize, maxBatches, () ->
                refreshTokenRepository.deleteExpiredBatchBefore(cutoff, batchSize));
    }

    private int deleteInBoundedBatches(int batchSize, int maxBatches, IntSupplier batchDeleter) {
        int totalDeleted = 0;
        for (int batch = 0; batch < maxBatches; batch++) {
            Integer deleted = requiresNewTxTemplate.execute(status -> batchDeleter.getAsInt());
            int count = deleted != null ? deleted : 0;
            totalDeleted += count;
            if (count < batchSize) {
                break;
            }
        }
        return totalDeleted;
    }

    private Integer executeIsolatedCategory(String category, IntSupplier work) {
        try {
            int deleted = work.getAsInt();
            if (deleted > 0) {
                Counter.builder("runweave.retention.cleanup.deleted")
                        .tag("category", category)
                        .description("Number of rows deleted by retention cleanup")
                        .register(meterRegistry)
                        .increment(deleted);
                log.info("Retention cleanup removed {} row(s) from {}", deleted, category);
            }
            return deleted;
        } catch (Exception ex) {
            Counter.builder("runweave.retention.cleanup.failures")
                    .tag("category", category)
                    .description("Number of failed retention cleanup runs by category")
                    .register(meterRegistry)
                    .increment();
            log.error("Retention cleanup failed for category {}: {}", category, ex.getMessage(), ex);
            return null;
        }
    }

    public record RetentionCleanupSummary(
            int deletedOutboxEvents,
            int deletedJobLogs,
            int deletedRefreshTokens,
            int deletedDemoRecords,
            int failedCategories
    ) {
        public RetentionCleanupSummary(
                int deletedOutboxEvents,
                int deletedJobLogs,
                int deletedRefreshTokens,
                int failedCategories
        ) {
            this(deletedOutboxEvents, deletedJobLogs, deletedRefreshTokens, 0, failedCategories);
        }

        public int totalDeleted() {
            return deletedOutboxEvents + deletedJobLogs + deletedRefreshTokens + deletedDemoRecords;
        }
    }
}
