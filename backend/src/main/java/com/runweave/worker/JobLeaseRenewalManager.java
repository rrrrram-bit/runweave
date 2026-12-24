package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.job.JobRepository;
import com.runweave.job.RedisQueueService;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Manages fenced PostgreSQL lease renewals for active job executions using a shared,
 * bounded {@link ScheduledExecutorService} and monotonic safety-cutoff tracking.
 */
@Service
@Profile({"worker", "all"})
public class JobLeaseRenewalManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(JobLeaseRenewalManager.class);
    private static final long SHUTDOWN_AWAIT_SECONDS = 2L;
    private static final long REDIS_MIRROR_SHUTDOWN_AWAIT_SECONDS = 1L;

    private final JobRepository jobRepository;
    private final RedisQueueService redisQueueService;
    private final RunWeaveProperties properties;
    private final TransactionTemplate txTemplate;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService redisMirrorExecutor;
    private final LongSupplier nanoTimeSource;
    private final Supplier<Instant> instantSource;
    private final boolean ownsScheduler;
    private final boolean ownsRedisMirrorExecutor;
    private final AtomicInteger activeRenewals = new AtomicInteger(0);

    @Autowired
    public JobLeaseRenewalManager(
            JobRepository jobRepository,
            RedisQueueService redisQueueService,
            RunWeaveProperties properties,
            PlatformTransactionManager transactionManager
    ) {
        this(
                jobRepository,
                redisQueueService,
                properties,
                transactionManager,
                createBoundedScheduler(properties),
                createBoundedRedisMirrorExecutor(properties),
                System::nanoTime,
                Instant::now,
                true,
                true
        );
    }

    JobLeaseRenewalManager(
            JobRepository jobRepository,
            RedisQueueService redisQueueService,
            RunWeaveProperties properties,
            PlatformTransactionManager transactionManager,
            ScheduledExecutorService scheduler,
            LongSupplier nanoTimeSource,
            boolean ownsScheduler
    ) {
        this(
                jobRepository,
                redisQueueService,
                properties,
                transactionManager,
                scheduler,
                createBoundedRedisMirrorExecutor(properties),
                nanoTimeSource,
                Instant::now,
                ownsScheduler,
                true
        );
    }

    JobLeaseRenewalManager(
            JobRepository jobRepository,
            RedisQueueService redisQueueService,
            RunWeaveProperties properties,
            PlatformTransactionManager transactionManager,
            ScheduledExecutorService scheduler,
            LongSupplier nanoTimeSource,
            Supplier<Instant> instantSource,
            boolean ownsScheduler
    ) {
        this(
                jobRepository,
                redisQueueService,
                properties,
                transactionManager,
                scheduler,
                createBoundedRedisMirrorExecutor(properties),
                nanoTimeSource,
                instantSource,
                ownsScheduler,
                true
        );
    }

    JobLeaseRenewalManager(
            JobRepository jobRepository,
            RedisQueueService redisQueueService,
            RunWeaveProperties properties,
            PlatformTransactionManager transactionManager,
            ScheduledExecutorService scheduler,
            ExecutorService redisMirrorExecutor,
            LongSupplier nanoTimeSource,
            boolean ownsScheduler,
            boolean ownsRedisMirrorExecutor
    ) {
        this(
                jobRepository,
                redisQueueService,
                properties,
                transactionManager,
                scheduler,
                redisMirrorExecutor,
                nanoTimeSource,
                Instant::now,
                ownsScheduler,
                ownsRedisMirrorExecutor
        );
    }

    JobLeaseRenewalManager(
            JobRepository jobRepository,
            RedisQueueService redisQueueService,
            RunWeaveProperties properties,
            PlatformTransactionManager transactionManager,
            ScheduledExecutorService scheduler,
            ExecutorService redisMirrorExecutor,
            LongSupplier nanoTimeSource,
            Supplier<Instant> instantSource,
            boolean ownsScheduler,
            boolean ownsRedisMirrorExecutor
    ) {
        this.jobRepository = Objects.requireNonNull(jobRepository, "jobRepository must not be null");
        this.redisQueueService = Objects.requireNonNull(redisQueueService, "redisQueueService must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.txTemplate = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
        this.txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler must not be null");
        this.redisMirrorExecutor = Objects.requireNonNull(redisMirrorExecutor, "redisMirrorExecutor must not be null");
        this.nanoTimeSource = Objects.requireNonNull(nanoTimeSource, "nanoTimeSource must not be null");
        this.instantSource = Objects.requireNonNull(instantSource, "instantSource must not be null");
        this.ownsScheduler = ownsScheduler;
        this.ownsRedisMirrorExecutor = ownsRedisMirrorExecutor;
    }

    private static ExecutorService createBoundedRedisMirrorExecutor(RunWeaveProperties properties) {
        int maxConcurrency = Math.max(1, properties.worker().maxConcurrency());
        int poolSize = Math.min(Math.max(1, maxConcurrency), 4);
        int queueCapacity = Math.max(16, maxConcurrency * 4);
        AtomicInteger counter = new AtomicInteger(1);
        ThreadFactory factory = runnable -> {
            Thread t = new Thread(runnable, "lease-redis-mirror-" + counter.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                poolSize,
                poolSize,
                30L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                factory,
                new ThreadPoolExecutor.DiscardOldestPolicy()
        );
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    private static ScheduledExecutorService createBoundedScheduler(RunWeaveProperties properties) {
        int maxConcurrency = Math.max(1, properties.worker().maxConcurrency());
        int poolSize = Math.min(Math.max(2, maxConcurrency), 16);
        AtomicInteger counter = new AtomicInteger(1);
        ThreadFactory factory = runnable -> {
            Thread t = new Thread(runnable, "lease-renewal-" + counter.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(poolSize, factory);
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    /**
     * Validates the claimed lease against claim-time expiry and monotonic dispatch delay, then
     * schedules fixed-delay periodic PostgreSQL lease renewals bounded by {@code maxConcurrency}
     * without issuing a redundant synchronous database update at start.
     */
    public LeaseRenewalHandle startRenewal(ClaimedJob claim, ExecutionControl executionControl) {
        Objects.requireNonNull(claim, "claim must not be null");
        Objects.requireNonNull(executionControl, "executionControl must not be null");

        if (executionControl.isExpired() || executionControl.isCancelled()) {
            return LeaseRenewalHandle.noop();
        }

        Instant now = instantSource.get();
        if (!claim.leaseExpiresAt().isAfter(now)) {
            log.warn("Claimed lease already expired for job {} execution {} (leaseExpiresAt={}); cancelling before execution",
                    claim.jobId(), claim.executionId(), claim.leaseExpiresAt());
            executionControl.cancel(CancellationReason.LEASE_LOST);
            return LeaseRenewalHandle.noop();
        }

        long safetyWindowNanos = TimeUnit.MILLISECONDS.toNanos(properties.worker().effectiveLeaseSafetyWindowMs());
        long renewalIntervalNanos = TimeUnit.MILLISECONDS.toNanos(properties.worker().effectiveLeaseRenewalIntervalMs());
        long nowNanos = nanoTimeSource.getAsLong();
        long initialConfirmedNanos = nowNanos;
        long remainingSafetyNanos = safetyWindowNanos;
        if (claim.claimStartedNanos() != null) {
            long elapsedSinceClaimNanos = Math.max(0L, nowNanos - claim.claimStartedNanos());
            if (elapsedSinceClaimNanos >= safetyWindowNanos) {
                log.warn("Worker dispatch delayed past lease safety window for job {} execution {} (elapsed={}ms >= {}ms); cancelling before execution",
                        claim.jobId(), claim.executionId(),
                        TimeUnit.NANOSECONDS.toMillis(elapsedSinceClaimNanos),
                        TimeUnit.NANOSECONDS.toMillis(safetyWindowNanos));
                executionControl.cancel(CancellationReason.LEASE_LOST);
                return LeaseRenewalHandle.noop();
            }
            initialConfirmedNanos = claim.claimStartedNanos();
            remainingSafetyNanos = safetyWindowNanos - elapsedSinceClaimNanos;
        }

        int maxConcurrency = Math.max(1, properties.worker().maxConcurrency());
        if (!reserveRenewalSlot(maxConcurrency)) {
            log.warn("Lease renewal scheduler at max concurrency ({}); cancelling execution {} for job {}",
                    maxConcurrency, claim.executionId(), claim.jobId());
            executionControl.cancel(CancellationReason.LEASE_LOST);
            return LeaseRenewalHandle.noop();
        }

        ActiveRenewalHandle handle = new ActiveRenewalHandle(
                claim, executionControl, safetyWindowNanos, renewalIntervalNanos, initialConfirmedNanos);

        try {
            AutoCloseable cancelReg = executionControl.onCancel(handle::stopScheduling);
            handle.setCancelListenerRegistration(cancelReg);

            long initialDelayNanos = Math.max(1L, Math.min(renewalIntervalNanos, remainingSafetyNanos));
            if (!handle.scheduleNext(initialDelayNanos)) {
                handle.close();
                return LeaseRenewalHandle.noop();
            }

            if (handle.isClosed() || executionControl.isCancelled()) {
                handle.close();
                return LeaseRenewalHandle.noop();
            }
            return handle;
        } catch (RuntimeException | Error ex) {
            handle.close();
            throw ex;
        }
    }

    private boolean reserveRenewalSlot(int maxConcurrency) {
        while (true) {
            int current = activeRenewals.get();
            if (current >= maxConcurrency) {
                return false;
            }
            if (activeRenewals.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    private void mirrorLeaseToRedisQuietly(ClaimedJob claim, Instant newExpiry) {
        if (redisMirrorExecutor.isShutdown()) {
            return;
        }
        var jobId = claim.jobId();
        var executionId = claim.executionId();
        long expiresAtEpochMs = newExpiry.toEpochMilli();
        try {
            redisMirrorExecutor.execute(() -> {
                try {
                    redisQueueService.registerLease(jobId, executionId, expiresAtEpochMs);
                } catch (Exception ex) {
                    log.warn("Best-effort Redis lease mirror update failed for job {} execution {}: {}",
                            jobId, executionId, ex.getClass().getSimpleName());
                }
            });
        } catch (RejectedExecutionException ex) {
            log.debug("Skipped best-effort Redis lease mirror for job {} execution {}: {}",
                    jobId, executionId, ex.getClass().getSimpleName());
        }
    }

    public void removeLeaseMirrorQuietly(ClaimedJob claim) {
        if (claim == null || redisMirrorExecutor.isShutdown()) {
            return;
        }
        var jobId = claim.jobId();
        var executionId = claim.executionId();
        try {
            redisMirrorExecutor.execute(() -> {
                try {
                    redisQueueService.removeLease(jobId, executionId);
                } catch (Exception ex) {
                    log.warn("Best-effort Redis lease removal failed for job {} execution {}: {}",
                            jobId, executionId, ex.getClass().getSimpleName());
                }
            });
        } catch (RejectedExecutionException ex) {
            log.debug("Skipped best-effort Redis lease removal for job {} execution {}: {}",
                    jobId, executionId, ex.getClass().getSimpleName());
        }
    }

    ExecutorService redisMirrorExecutor() {
        return redisMirrorExecutor;
    }

    @PreDestroy
    @Override
    public void close() {
        if (ownsScheduler) {
            shutdownExecutorBounded(scheduler, SHUTDOWN_AWAIT_SECONDS, "scheduler");
        }
        if (ownsRedisMirrorExecutor) {
            shutdownExecutorBounded(redisMirrorExecutor, REDIS_MIRROR_SHUTDOWN_AWAIT_SECONDS, "redisMirrorExecutor");
        }
    }

    private void shutdownExecutorBounded(ExecutorService executor, long awaitSeconds, String name) {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(awaitSeconds, TimeUnit.SECONDS)) {
                log.warn("JobLeaseRenewalManager {} did not terminate within {}s", name, awaitSeconds);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public interface LeaseRenewalHandle extends AutoCloseable {
        @Override
        void close();

        static LeaseRenewalHandle noop() {
            return () -> {};
        }
    }

    private record RenewalOutcome(boolean continueRenewing, long nextDelayNanos) {
        static RenewalOutcome stop() {
            return new RenewalOutcome(false, 0L);
        }

        static RenewalOutcome scheduleAfter(long delayNanos) {
            return new RenewalOutcome(true, Math.max(1L, delayNanos));
        }
    }

    private final class ActiveRenewalHandle implements LeaseRenewalHandle {
        private ClaimedJob claim;
        private ExecutionControl executionControl;
        private final long safetyWindowNanos;
        private final long renewalIntervalNanos;
        private volatile long lastConfirmedNanos;
        private volatile boolean confirmedOnce;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicBoolean slotReleased = new AtomicBoolean(false);
        private final Object inFlightLock = new Object();
        private volatile ScheduledFuture<?> future;
        private volatile AutoCloseable cancelListenerRegistration;

        ActiveRenewalHandle(
                ClaimedJob claim,
                ExecutionControl executionControl,
                long safetyWindowNanos,
                long renewalIntervalNanos,
                long initialConfirmedNanos
        ) {
            this.claim = claim;
            this.executionControl = executionControl;
            this.safetyWindowNanos = safetyWindowNanos;
            this.renewalIntervalNanos = renewalIntervalNanos;
            // Anchor safety cutoff monotonically to the freshly committed PostgreSQL claim lease.
            this.lastConfirmedNanos = initialConfirmedNanos;
            this.confirmedOnce = true;
        }

        boolean scheduleNext(long delayNanos) {
            synchronized (inFlightLock) {
                ClaimedJob currentClaim = this.claim;
                ExecutionControl currentControl = this.executionControl;
                if (closed.get() || currentClaim == null || currentControl == null
                        || currentControl.isExpired() || currentControl.isCancelled()) {
                    return false;
                }
                try {
                    ScheduledFuture<?> nextFuture = scheduler.schedule(
                            this::scheduledTick,
                            Math.max(1L, delayNanos),
                            TimeUnit.NANOSECONDS
                    );
                    this.future = nextFuture;
                    if (closed.get() || currentControl.isCancelled()) {
                        nextFuture.cancel(false);
                        return false;
                    }
                    return true;
                } catch (RejectedExecutionException ex) {
                    log.warn("Lease renewal scheduler rejected task for job {} execution {}",
                            currentClaim.jobId(), currentClaim.executionId());
                    currentControl.cancel(CancellationReason.LEASE_LOST);
                    return false;
                }
            }
        }

        void setCancelListenerRegistration(AutoCloseable registration) {
            this.cancelListenerRegistration = registration;
            if (closed.get() && registration != null) {
                closeQuietly(registration);
            }
        }

        boolean isClosed() {
            return closed.get();
        }

        void stopScheduling() {
            ScheduledFuture<?> f = this.future;
            if (f != null) {
                f.cancel(false);
            }
        }

        void scheduledTick() {
            if (closed.get()) {
                return;
            }
            RenewalOutcome outcome = performRenewalStep(false);
            if (!outcome.continueRenewing()) {
                stopScheduling();
                return;
            }
            if (!scheduleNext(outcome.nextDelayNanos())) {
                stopScheduling();
            }
        }

        RenewalOutcome performRenewalStep(boolean initialAttempt) {
            synchronized (inFlightLock) {
                ClaimedJob currentClaim = this.claim;
                ExecutionControl currentControl = this.executionControl;
                if (closed.get() || currentClaim == null || currentControl == null
                        || currentControl.isExpired() || currentControl.isCancelled()) {
                    return RenewalOutcome.stop();
                }

                long renewalStartedNanos = nanoTimeSource.getAsLong();
                try {
                    long leaseDurationMs = properties.worker().effectiveLeaseDurationMs();
                    Optional<Instant> renewedExpiry = txTemplate.execute(status ->
                            jobRepository.renewLeaseFenced(
                                    currentClaim.jobId(),
                                    currentClaim.executionId(),
                                    currentClaim.workerId(),
                                    currentClaim.leaseEpoch(),
                                    currentClaim.leaseToken(),
                                    leaseDurationMs
                            ));

                    if (renewedExpiry != null && renewedExpiry.isPresent()) {
                        if (currentControl.isExpired() || currentControl.isCancelled()) {
                            return RenewalOutcome.stop();
                        }
                        long finishNanos = nanoTimeSource.getAsLong();
                        long elapsedSinceStartNanos = finishNanos - renewalStartedNanos;
                        if (elapsedSinceStartNanos >= safetyWindowNanos) {
                            log.warn("Lease renewal exceeded safety window for job {} execution {} (elapsed={}ms); cancelling",
                                    currentClaim.jobId(), currentClaim.executionId(),
                                    TimeUnit.NANOSECONDS.toMillis(elapsedSinceStartNanos));
                            currentControl.cancel(CancellationReason.LEASE_LOST);
                            return RenewalOutcome.stop();
                        }
                        lastConfirmedNanos = renewalStartedNanos;
                        confirmedOnce = true;
                        log.debug("Renewed lease for job {} execution {} epoch {}",
                                currentClaim.jobId(), currentClaim.executionId(), currentClaim.leaseEpoch());
                        mirrorLeaseToRedisQuietly(currentClaim, renewedExpiry.get());
                        long remainingSafetyNanos = (lastConfirmedNanos + safetyWindowNanos) - finishNanos;
                        long nextDelayNanos = Math.min(renewalIntervalNanos, remainingSafetyNanos);
                        return RenewalOutcome.scheduleAfter(nextDelayNanos);
                    }

                    log.warn("Confirmed lease loss for job {} execution {} worker {} epoch {}",
                            currentClaim.jobId(), currentClaim.executionId(),
                            currentClaim.workerId(), currentClaim.leaseEpoch());
                    currentControl.cancel(CancellationReason.LEASE_LOST);
                    return RenewalOutcome.stop();
                } catch (DataAccessException | TransactionException ex) {
                    if (initialAttempt || !confirmedOnce) {
                        log.warn("Initial lease confirmation failed for job {} execution {} ({}); failing closed",
                                currentClaim.jobId(), currentClaim.executionId(), ex.getClass().getSimpleName());
                        currentControl.cancel(CancellationReason.LEASE_LOST);
                        return RenewalOutcome.stop();
                    }
                    long failureNanos = nanoTimeSource.getAsLong();
                    long remainingSafetyNanos = (lastConfirmedNanos + safetyWindowNanos) - failureNanos;
                    if (remainingSafetyNanos <= 0L) {
                        log.warn("Lease renewal safety cutoff exceeded for job {} execution {} after transient {}: cancelling",
                                currentClaim.jobId(), currentClaim.executionId(), ex.getClass().getSimpleName());
                        currentControl.cancel(CancellationReason.LEASE_LOST);
                        return RenewalOutcome.stop();
                    }
                    if (currentControl.isExpired() || currentControl.isCancelled()) {
                        return RenewalOutcome.stop();
                    }
                    // Retry promptly within the remaining safety window rather than waiting a full interval past expiry
                    long nextDelayNanos = Math.min(renewalIntervalNanos, Math.max(1L, remainingSafetyNanos / 2L));
                    log.warn("Transient lease renewal failure for job {} execution {} ({}); retrying in {}ms (remainingSafety={}ms)",
                            currentClaim.jobId(), currentClaim.executionId(), ex.getClass().getSimpleName(),
                            TimeUnit.NANOSECONDS.toMillis(nextDelayNanos),
                            TimeUnit.NANOSECONDS.toMillis(remainingSafetyNanos));
                    return RenewalOutcome.scheduleAfter(nextDelayNanos);
                } catch (RuntimeException ex) {
                    log.error("Unexpected lease renewal error for job {} execution {} ({}): failing closed",
                            currentClaim.jobId(), currentClaim.executionId(), ex.getClass().getSimpleName());
                    currentControl.cancel(CancellationReason.LEASE_LOST);
                    return RenewalOutcome.stop();
                } catch (Error err) {
                    try {
                        currentControl.cancel(CancellationReason.LEASE_LOST);
                    } catch (Throwable suppressed) {
                        err.addSuppressed(suppressed);
                    }
                    throw err;
                }
            }
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            stopScheduling();
            AutoCloseable reg = this.cancelListenerRegistration;
            this.cancelListenerRegistration = null;
            if (reg != null) {
                closeQuietly(reg);
            }
            synchronized (inFlightLock) {
                this.future = null;
                this.claim = null;
                this.executionControl = null;
            }
            if (slotReleased.compareAndSet(false, true)) {
                activeRenewals.decrementAndGet();
            }
        }

        private static void closeQuietly(AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // Best-effort cleanup
            }
        }
    }
}
