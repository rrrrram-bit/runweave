package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.worker.handler.CancellationReason;
import com.runweave.worker.handler.ExecutionControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Polls PostgreSQL for eligible jobs via {@link JobClaimService}, enforces bounded local concurrency
 * using {@code maxConcurrency}, dispatches executions through {@link JobExecutionRunner}, and
 * coordinates graceful drain, forced {@link CancellationReason#WORKER_SHUTDOWN} cancellation,
 * and deferred quiescent cleanup.
 */
@Service
@Profile({"worker", "all"})
public class WorkerPoller implements SmartLifecycle {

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

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean acceptingPolls = new AtomicBoolean(false);
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final AtomicBoolean resourcesCleanedUp = new AtomicBoolean(false);
    private final AtomicInteger inFlightClaims = new AtomicInteger(0);
    private final AtomicInteger activeExecutions = new AtomicInteger(0);

    private volatile ScheduledExecutorService pollScheduler;
    private volatile ExecutorService executionExecutor;
    private volatile ScheduledFuture<?> pollFuture;
    private volatile ExecutionControl workerControl;

    @Autowired
    public WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties,
            @Value("${runweave.worker.poll-initial-delay-ms:0}") long pollInitialDelayMs
    ) {
        this(registrationService, jobClaimService, jobExecutionRunner, properties,
                pollInitialDelayMs, null, null, true);
    }

    WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties
    ) {
        this(registrationService, jobClaimService, jobExecutionRunner, properties,
                0L, null, null, true);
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
                0L, pollScheduler, executionExecutor, ownsExecutors);
    }

    private WorkerPoller(
            WorkerRegistrationService registrationService,
            JobClaimService jobClaimService,
            JobExecutionRunner jobExecutionRunner,
            RunWeaveProperties properties,
            long pollInitialDelayMs,
            ScheduledExecutorService pollScheduler,
            ExecutorService executionExecutor,
            boolean ownsExecutors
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
                this.acceptingPolls.set(true);
                this.running.set(true);
            }

            long pollIntervalMs = properties.worker().effectivePollIntervalMs();
            this.pollFuture = this.pollScheduler.scheduleWithFixedDelay(
                    this::runPollCycleSafely,
                    this.pollInitialDelayMs,
                    pollIntervalMs,
                    TimeUnit.MILLISECONDS
            );
            log.info("WorkerPoller started for worker {} (maxConcurrency={}, pollIntervalMs={})",
                    registrationService.getWorkerId(),
                    properties.worker().maxConcurrency(),
                    pollIntervalMs);
        }
    }

    @Override
    public void stop() {
        synchronized (lifecycleLock) {
            if (!running.compareAndSet(true, false)) {
                return;
            }
            // 1. Stop accepting new poll cycles and cancel future scheduled polling without interrupting in-flight claims
            acceptingPolls.set(false);
            ScheduledFuture<?> future = this.pollFuture;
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

    private void runPollCycleSafely() {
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
        while (acceptingPolls.get()) {
            if (!capacitySemaphore.tryAcquire()) {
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
                    log.debug("No queued jobs available for worker {}", workerId);
                    return;
                }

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
