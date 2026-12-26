package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.EnumMap;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Signal-driven + fallback PostgreSQL job poller via {@link JobClaimService}, enforces bounded
 * local concurrency using {@code maxConcurrency}, dispatches executions through
 * {@link JobExecutionRunner}, and coordinates graceful drain, forced
 * {@link CancellationReason#WORKER_SHUTDOWN} cancellation, and deferred quiescent cleanup.
 */
@Service
@Profile({"worker", "all"})
public class WorkerPoller implements SmartLifecycle {

    public enum WakeupReason {
        WAKEUP,
        FALLBACK,
        CAPACITY_RELEASE
    }

    private static final Logger log = LoggerFactory.getLogger(WorkerPoller.class);
    public static final int LIFECYCLE_PHASE = WorkerRegistrationService.LIFECYCLE_PHASE + 10;

    private final WorkerRegistrationService registrationService;
    private final JobClaimService jobClaimService;
    private final JobExecutionRunner jobExecutionRunner;
    private final RunWeaveProperties properties;
    private final long pollInitialDelayMs;
    private final Semaphore capacitySemaphore;
    private final boolean ownsExecutors;

    private final Object lifecycleLock = new Object();
    private final Object runtimeLock = new Object();
    private final ReentrantLock pollExecutionLock = new ReentrantLock();
    private final ReentrantLock wakeupLock = new ReentrantLock();
    private final Condition wakeupCondition = wakeupLock.newCondition();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean acceptingPolls = new AtomicBoolean(false);
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final AtomicBoolean resourcesCleanedUp = new AtomicBoolean(false);
    private final AtomicInteger inFlightClaims = new AtomicInteger(0);
    private final AtomicInteger activeExecutions = new AtomicInteger(0);

    private final EnumMap<WakeupReason, Counter> pollCycleCounters = new EnumMap<>(WakeupReason.class);
    private final Counter claimedCounter;
    private final Counter emptyClaimCounter;
    private final Counter errorClaimCounter;

    private boolean wakeupPending = false;
    private boolean capacitySaturated = false;
    private WakeupReason pendingReason = WakeupReason.FALLBACK;

    private volatile ScheduledExecutorService pollScheduler;
    private volatile ExecutorService executionExecutor;
    private volatile Future<?> pollFuture;
    private volatile ExecutionControl workerControl;

    @Autowired
    public WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties,
            @Value("${runweave.worker.poll-initial-delay-ms:0}") long pollInitialDelayMs,
            MeterRegistry meterRegistry
    ) {
        this(registrationService, jobClaimService, jobExecutionRunner, properties,
                pollInitialDelayMs, null, null, true, meterRegistry);
    }

    WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties,
            long pollInitialDelayMs
    ) {
        this(registrationService, jobClaimService, jobExecutionRunner, properties,
                pollInitialDelayMs, null, null, true, new SimpleMeterRegistry());
    }

    WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties
    ) {
        this(registrationService, jobClaimService, jobExecutionRunner, properties,
                0L, null, null, true, new SimpleMeterRegistry());
    }

    WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties,
            ScheduledExecutorService pollScheduler,
            ExecutorService executionExecutor,
            boolean ownsExecutors
    ) {
        this(registrationService, jobClaimService, jobExecutionRunner, properties,
                0L, pollScheduler, executionExecutor, ownsExecutors, new SimpleMeterRegistry());
    }

    private WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties,
            long pollInitialDelayMs,
            ScheduledExecutorService pollScheduler,
            ExecutorService executionExecutor,
            boolean ownsExecutors,
            MeterRegistry meterRegistry
    ) {
        this.registrationService = Objects.requireNonNull(
                registrationService, "registrationService must not be null");
        this.jobClaimService = Objects.requireNonNull(jobClaimService, "jobClaimService must not be null");
        this.jobExecutionRunner = Objects.requireNonNull(
                jobExecutionRunner, "jobExecutionRunner must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.pollInitialDelayMs = Math.max(0L, pollInitialDelayMs);
        int maxConcurrency = Math.max(1, properties.worker().maxConcurrency());
        this.capacitySemaphore = new Semaphore(maxConcurrency);
        this.pollScheduler = pollScheduler;
        this.executionExecutor = executionExecutor;
        this.ownsExecutors = ownsExecutors;

        Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        for (WakeupReason reason : WakeupReason.values()) {
            pollCycleCounters.put(reason, Counter.builder("runweave.worker.poll.cycles")
                    .description("Worker polling cycles executed by wake-up trigger")
                    .tag("trigger", reason.name())
                    .register(meterRegistry));
        }
        this.claimedCounter = Counter.builder("runweave.worker.claim.attempts")
                .description("Worker PostgreSQL claim attempt outcomes")
                .tag("outcome", "claimed")
                .register(meterRegistry);
        this.emptyClaimCounter = Counter.builder("runweave.worker.claim.attempts")
                .description("Worker PostgreSQL claim attempt outcomes")
                .tag("outcome", "empty")
                .register(meterRegistry);
        this.errorClaimCounter = Counter.builder("runweave.worker.claim.attempts")
                .description("Worker PostgreSQL claim attempt outcomes")
                .tag("outcome", "error")
                .register(meterRegistry);
    }

    @Override
    public void start() {
        synchronized (lifecycleLock) {
            if (running.get()) {
                return;
            }
            if (!registrationService.isRegistered()) {
                throw new IllegalStateException(
                        "WorkerPoller cannot start before WorkerRegistrationService has registered");
            }

            synchronized (runtimeLock) {
                this.shutdownRequested.set(false);
                this.resourcesCleanedUp.set(false);
                this.workerControl = ExecutionControl.unbounded();
                if (ownsExecutors) {
                    this.pollScheduler = createPollScheduler();
                    this.executionExecutor = createExecutionExecutor();
                } else {
                    Objects.requireNonNull(this.pollScheduler, "pollScheduler must not be null");
                    Objects.requireNonNull(this.executionExecutor, "executionExecutor must not be null");
                }
                wakeupLock.lock();
                try {
                    this.wakeupPending = false;
                    this.capacitySaturated = false;
                    this.pendingReason = WakeupReason.FALLBACK;
                } finally {
                    wakeupLock.unlock();
                }
                this.acceptingPolls.set(true);
                this.running.set(true);
            }

            long fallbackIntervalMs = properties.worker().effectivePollIntervalMs();
            if (this.pollInitialDelayMs > 0L) {
                this.pollFuture = this.pollScheduler.schedule(
                        this::runPollerLoop, this.pollInitialDelayMs, TimeUnit.MILLISECONDS);
            } else {
                this.pollFuture = this.pollScheduler.submit(this::runPollerLoop);
            }
            log.info("WorkerPoller started for worker {} (maxConcurrency={}, fallbackPollIntervalMs={}, wakeupEnabled={})",
                    registrationService.getWorkerId(),
                    properties.worker().maxConcurrency(),
                    fallbackIntervalMs,
                    properties.worker().wakeupEnabled());
        }
    }

    /**
     * Signals the idle polling loop to wake immediately and check PostgreSQL for ready jobs.
     * Safe to invoke from any thread; co-occurring notifications are coalesced without loss.
     */
    public void signalWakeup() {
        signalWakeup(WakeupReason.WAKEUP);
    }

    private void signalWakeup(WakeupReason reason) {
        if (!acceptingPolls.get()) {
            return;
        }
        wakeupLock.lock();
        try {
            if (!acceptingPolls.get()) {
                return;
            }
            if (!wakeupPending || reason == WakeupReason.WAKEUP) {
                pendingReason = reason;
            }
            wakeupPending = true;
            wakeupCondition.signalAll();
        } finally {
            wakeupLock.unlock();
        }
    }

    @Override
    public void stop() {
        synchronized (lifecycleLock) {
            if (!running.compareAndSet(true, false)) {
                return;
            }
            // 1. Stop accepting new poll cycles and wake any idle wait without interrupting in-flight claims
            acceptingPolls.set(false);
            wakeupLock.lock();
            try {
                wakeupPending = false;
                capacitySaturated = false;
                wakeupCondition.signalAll();
            } finally {
                wakeupLock.unlock();
            }
            Future<?> future = this.pollFuture;
            this.pollFuture = null;
            if (future != null) {
                future.cancel(false);
            }
            if (ownsExecutors && pollScheduler != null) {
                pollScheduler.shutdown();
            }
        }

        String workerId = registrationService.getWorkerId();
        log.info("WorkerPoller initiating graceful shutdown for worker {}", workerId);

        // 2. Promptly transition worker to DRAINING (heartbeats continue; conditional capacity blocks new DB claims)
        try {
            registrationService.markDraining();
        } catch (RuntimeException ex) {
            log.warn("Failed to transition worker {} to DRAINING during poller shutdown: {}",
                    workerId, ex.getClass().getSimpleName());
        }

        // 3. Wait boundedly for any in-flight claim to finish and dispatch
        long cleanupMs = properties.worker().effectiveShutdownCleanupTimeoutMs();
        awaitInFlightClaimsBounded(cleanupMs);

        // 4. Allow active handlers to finish within the graceful shutdown period
        long graceMs = properties.worker().effectiveShutdownGracePeriodMs();
        boolean quiescentGracefully = awaitQuiescentBounded(graceMs);

        if (quiescentGracefully) {
            log.info("WorkerPoller drained all active executions gracefully for worker {}", workerId);
        } else {
            log.warn("WorkerPoller grace period ({}ms) expired (inFlightClaims={}, activeExecutions={}) for worker {}; "
                            + "cancelling worker ExecutionControl with WORKER_SHUTDOWN",
                    graceMs, inFlightClaims.get(), activeExecutions.get(), workerId);
            ExecutionControl control = this.workerControl;
            if (control != null) {
                control.cancel(CancellationReason.WORKER_SHUTDOWN);
            }

            boolean quiescentAfterCancel = awaitQuiescentBounded(cleanupMs);
            if (quiescentAfterCancel) {
                log.info("WorkerPoller finished forced-cancellation cleanup for worker {}", workerId);
            } else {
                log.warn("WorkerPoller cleanup timeout ({}ms) expired (inFlightClaims={}, activeExecutions={}) "
                                + "for worker {}; deferring resource cleanup until quiescent and preserving DRAINING",
                        cleanupMs, inFlightClaims.get(), activeExecutions.get(), workerId);
            }
        }

        // 5. Request quiescent cleanup; only executes once inFlightClaims == 0 && activeExecutions == 0
        synchronized (runtimeLock) {
            shutdownRequested.set(true);
        }
        maybeCompleteShutdownIfQuiescent();
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            if (callback != null) {
                callback.run();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return LIFECYCLE_PHASE;
    }

    private void runPollerLoop() {
        long fallbackIntervalMs = properties.worker().effectivePollIntervalMs();
        while (acceptingPolls.get() && !Thread.currentThread().isInterrupted()) {
            WakeupReason reason = consumeWakeupReason();
            pollCycleCounters.get(reason).increment();
            pollOnceSafely();
            if (!acceptingPolls.get() || Thread.currentThread().isInterrupted()) {
                break;
            }
            awaitNextCycle(fallbackIntervalMs);
        }
    }

    private WakeupReason consumeWakeupReason() {
        wakeupLock.lock();
        try {
            WakeupReason reason = wakeupPending ? pendingReason : WakeupReason.FALLBACK;
            wakeupPending = false;
            capacitySaturated = false;
            pendingReason = WakeupReason.FALLBACK;
            return reason;
        } finally {
            wakeupLock.unlock();
        }
    }

    private void awaitNextCycle(long fallbackIntervalMs) {
        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1L, fallbackIntervalMs));
        wakeupLock.lock();
        try {
            while (acceptingPolls.get() && !wakeupPending && remainingNanos > 0L) {
                remainingNanos = wakeupCondition.awaitNanos(remainingNanos);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            wakeupLock.unlock();
        }
    }

    private void pollOnceSafely() {
        try {
            pollOnce();
        } catch (RuntimeException ex) {
            log.warn("Worker polling cycle failed for worker {} ({}); will retry next interval",
                    registrationService.getWorkerId(), ex.getClass().getSimpleName());
        }
    }

    void pollOnce() {
        if (!acceptingPolls.get() || !registrationService.isRegistered()) {
            return;
        }
        if (!pollExecutionLock.tryLock()) {
            return;
        }
        try {
            pollLoop();
        } finally {
            pollExecutionLock.unlock();
        }
    }

    private void pollLoop() {
        String workerId = registrationService.getWorkerId();
        while (acceptingPolls.get() && registrationService.isRegistered()) {
            if (!capacitySemaphore.tryAcquire()) {
                wakeupLock.lock();
                try {
                    if (capacitySemaphore.availablePermits() > 0 && acceptingPolls.get()) {
                        continue;
                    }
                    capacitySaturated = true;
                } finally {
                    wakeupLock.unlock();
                }
                return;
            }

            synchronized (runtimeLock) {
                if (!acceptingPolls.get()) {
                    capacitySemaphore.release();
                    return;
                }
                inFlightClaims.incrementAndGet();
            }

            boolean dispatched = false;
            try {
                Optional<ClaimedJob> claimedOpt = jobClaimService.tryClaimNext(workerId);
                if (claimedOpt.isEmpty()) {
                    emptyClaimCounter.increment();
                    log.debug("No queued jobs available for worker {}", workerId);
                    return;
                }
                claimedCounter.increment();

                ClaimedJob claimed = claimedOpt.get();
                log.info("Claimed job {} execution {} (type={}, attempt={}) for worker {}",
                        claimed.jobId(), claimed.executionId(), claimed.jobType(),
                        claimed.attemptNumber(), workerId);

                ExecutionControl parentControl = this.workerControl;
                if (parentControl == null) {
                    throw new IllegalStateException("Worker ExecutionControl is not initialized");
                }

                dispatchExecution(claimed, parentControl);
                dispatched = true;
            } catch (RuntimeException ex) {
                errorClaimCounter.increment();
                log.warn("Failed to claim or dispatch job for worker {} ({})",
                        workerId, ex.getClass().getSimpleName());
                return;
            } finally {
                if (!dispatched) {
                    capacitySemaphore.release();
                }
                synchronized (runtimeLock) {
                    inFlightClaims.decrementAndGet();
                    runtimeLock.notifyAll();
                }
                maybeCompleteShutdownIfQuiescent();
            }
        }
    }

    private void dispatchExecution(ClaimedJob claimed, ExecutionControl parentControl) {
        ExecutorService executor = this.executionExecutor;
        if (executor == null) {
            throw new IllegalStateException("Execution executor is not initialized");
        }

        synchronized (runtimeLock) {
            activeExecutions.incrementAndGet();
        }
        try {
            executor.execute(() -> {
                try {
                    jobExecutionRunner.execute(claimed, parentControl);
                } catch (RuntimeException ex) {
                    log.error("Unhandled error during execution of job {} execution {}: {}",
                            claimed.jobId(), claimed.executionId(), ex.getClass().getSimpleName());
                } finally {
                    capacitySemaphore.release();
                    signalCapacityReleasedIfWaiting();
                    synchronized (runtimeLock) {
                        activeExecutions.decrementAndGet();
                        runtimeLock.notifyAll();
                    }
                    maybeCompleteShutdownIfQuiescent();
                }
            });
        } catch (RejectedExecutionException ex) {
            synchronized (runtimeLock) {
                activeExecutions.decrementAndGet();
                runtimeLock.notifyAll();
            }
            maybeCompleteShutdownIfQuiescent();
            throw ex;
        }
    }

    private void signalCapacityReleasedIfWaiting() {
        if (!acceptingPolls.get()) {
            return;
        }
        wakeupLock.lock();
        try {
            if (!acceptingPolls.get() || !capacitySaturated) {
                return;
            }
            capacitySaturated = false;
            if (!wakeupPending) {
                pendingReason = WakeupReason.CAPACITY_RELEASE;
                wakeupPending = true;
            }
            wakeupCondition.signalAll();
        } finally {
            wakeupLock.unlock();
        }
    }

    void maybeCompleteShutdownIfQuiescent() {
        ExecutionControl controlToClose;
        ExecutorService executorToShutdown;
        ScheduledExecutorService schedulerToShutdown;

        synchronized (runtimeLock) {
            if (!shutdownRequested.get()
                    || inFlightClaims.get() > 0
                    || activeExecutions.get() > 0
                    || !resourcesCleanedUp.compareAndSet(false, true)) {
                return;
            }
            controlToClose = this.workerControl;
            this.workerControl = null;
            if (ownsExecutors) {
                executorToShutdown = this.executionExecutor;
                this.executionExecutor = null;
                schedulerToShutdown = this.pollScheduler;
                this.pollScheduler = null;
            } else {
                executorToShutdown = null;
                schedulerToShutdown = null;
            }
        }

        try {
            registrationService.markOfflineIfIdle();
        } catch (RuntimeException ex) {
            log.warn("Failed conditional OFFLINE transition for worker {}: {}",
                    registrationService.getWorkerId(), ex.getClass().getSimpleName());
        }

        if (controlToClose != null) {
            controlToClose.close();
        }
        if (executorToShutdown != null) {
            executorToShutdown.shutdownNow();
            awaitTerminationBounded(executorToShutdown, 1_000L, "executionExecutor");
        }
        if (schedulerToShutdown != null) {
            schedulerToShutdown.shutdownNow();
            awaitTerminationBounded(schedulerToShutdown, 1_000L, "pollScheduler");
        }
    }

    private void awaitInFlightClaimsBounded(long timeoutMs) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMs));
        synchronized (runtimeLock) {
            while (inFlightClaims.get() > 0) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    log.warn("Timed out waiting for {} in-flight claim(s) for worker {}",
                            inFlightClaims.get(), registrationService.getWorkerId());
                    break;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(runtimeLock, remainingNanos);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private boolean awaitQuiescentBounded(long timeoutMs) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMs));
        synchronized (runtimeLock) {
            while (inFlightClaims.get() > 0 || activeExecutions.get() > 0) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    return false;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(runtimeLock, remainingNanos);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return inFlightClaims.get() == 0 && activeExecutions.get() == 0;
                }
            }
            return true;
        }
    }

    private static ScheduledExecutorService createPollScheduler() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread t = new Thread(runnable, "worker-poller-1");
            t.setDaemon(true);
            return t;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private static ExecutorService createExecutionExecutor() {
        return Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("worker-exec-", 0).factory());
    }

    private static void awaitTerminationBounded(ExecutorService executor, long timeoutMs, String name) {
        try {
            if (!executor.awaitTermination(timeoutMs, TimeUnit.MILLISECONDS)) {
                log.warn("WorkerPoller {} did not terminate within {}ms", name, timeoutMs);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    int availableCapacityPermits() {
        return capacitySemaphore.availablePermits();
    }

    int activeExecutionCount() {
        return activeExecutions.get();
    }

    int inFlightClaimCount() {
        return inFlightClaims.get();
    }

    boolean isResourcesCleanedUp() {
        return resourcesCleanedUp.get();
    }

    ExecutionControl workerControl() {
        return workerControl;
    }
}
