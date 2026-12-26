package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.redis.RedisKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.info.BuildProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

@Service
@Profile({"worker", "all"})
public class WorkerRegistrationService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerRegistrationService.class);
    public static final int LIFECYCLE_PHASE = Integer.MAX_VALUE - 100;

    private final WorkerRepository workerRepository;
    private final StringRedisTemplate redisTemplate;
    private final RunWeaveProperties properties;
    private final TransactionTemplate txTemplate;
    private final String workerId;
    private final String hostname;
    private final String appVersion;
    private final Runnable offlineShutdownAction;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean registered = new AtomicBoolean(false);
    private final AtomicBoolean stopping = new AtomicBoolean(false);
    private final AtomicBoolean offlineDetected = new AtomicBoolean(false);
    private final AtomicBoolean offlineShutdownTriggered = new AtomicBoolean(false);
    private final AtomicReference<Instant> lastConfirmedHeartbeatAt = new AtomicReference<>();

    @Autowired
    public WorkerRegistrationService(WorkerRepository workerRepository,
                                     StringRedisTemplate redisTemplate,
                                     RunWeaveProperties properties,
                                     PlatformTransactionManager transactionManager,
                                     ObjectProvider<BuildProperties> buildProperties,
                                     ObjectProvider<ConfigurableApplicationContext> applicationContextProvider) {
        this(workerRepository, redisTemplate, properties, transactionManager, buildProperties,
                () -> closeApplicationContext(applicationContextProvider));
    }

    public WorkerRegistrationService(WorkerRepository workerRepository,
                                     StringRedisTemplate redisTemplate,
                                     RunWeaveProperties properties,
                                     PlatformTransactionManager transactionManager,
                                     ObjectProvider<BuildProperties> buildProperties) {
        this(workerRepository, redisTemplate, properties, transactionManager, buildProperties, (Runnable) null);
    }

    WorkerRegistrationService(WorkerRepository workerRepository,
                              StringRedisTemplate redisTemplate,
                              RunWeaveProperties properties,
                              PlatformTransactionManager transactionManager,
                              ObjectProvider<BuildProperties> buildProperties,
                              Runnable offlineShutdownAction) {
        this.workerRepository = workerRepository;
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.txTemplate = new TransactionTemplate(transactionManager);
        this.hostname = resolveHostname();
        this.workerId = this.hostname + "-worker-" + UUID.randomUUID();
        BuildProperties bp = buildProperties != null ? buildProperties.getIfAvailable() : null;
        this.appVersion = bp != null ? bp.getVersion() : "dev";
        this.offlineShutdownAction = Objects.requireNonNullElse(offlineShutdownAction, () -> {});
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getHostname() {
        return hostname;
    }

    public boolean isRegistered() {
        return registered.get();
    }

    public boolean isOfflineDetected() {
        return offlineDetected.get();
    }

    public Instant getLastConfirmedHeartbeatAt() {
        return lastConfirmedHeartbeatAt.get();
    }

    @Override
    public void start() {
        if (running.compareAndSet(false, true)) {
            stopping.set(false);
            offlineDetected.set(false);
            offlineShutdownTriggered.set(false);
            register();
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        stopping.set(true);
        markDraining();
        boolean wentOffline = markOfflineIfIdle();
        if (!wentOffline) {
            log.warn("Worker {} still has active jobs on shutdown; preserving DRAINING state", workerId);
        }
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } catch (RuntimeException e) {
            log.error("Shutdown failed for worker {}; aborting OFFLINE transition", workerId, e);
            throw e;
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

    public void register() {
        if (registered.get()) {
            return;
        }
        Instant confirmedAt = txTemplate.execute(status -> {
            Worker worker = new Worker();
            worker.setId(workerId);
            worker.setHostname(hostname);
            worker.setStatus(WorkerStatus.ACTIVE);
            worker.setMaxConcurrency(properties.worker().maxConcurrency());
            worker.setActiveJobs(0);
            worker.setVersion(appVersion);
            Instant now = Instant.now();
            worker.setRegisteredAt(now);
            worker.setLastHeartbeatAt(now);
            workerRepository.save(worker);
            return now;
        });
        lastConfirmedHeartbeatAt.set(confirmedAt != null ? confirmedAt : Instant.now());
        offlineDetected.set(false);
        stopping.set(false);
        registered.set(true);
        writeRedisHeartbeatQuietly(WorkerStatus.ACTIVE);
        log.info("Registered worker {} (hostname={}, maxConcurrency={})",
                workerId, hostname, properties.worker().maxConcurrency());
    }

    @Scheduled(fixedDelayString = "${runweave.worker.heartbeat-interval-ms:10000}",
               initialDelayString = "${runweave.worker.heartbeat-initial-delay-ms:${runweave.worker.heartbeat-interval-ms:10000}}")
    public void sendHeartbeat() {
        boolean isRegistered = registered.get();
        log.debug("Invoking sendHeartbeat for worker {} (registered={})", workerId, isRegistered);
        if (!isRegistered) {
            return;
        }
        Integer updated;
        WorkerStatus currentStatus;
        try {
            updated = txTemplate.execute(status -> workerRepository.updateHeartbeat(workerId));
            log.debug("Database heartbeat update result for worker {}: updated={}", workerId, updated);
            if (updated == null || updated == 0) {
                Worker observedWorker = workerRepository.findById(workerId).orElse(null);
                if (stopping.get()) {
                    log.debug("Skipped heartbeat update for worker {} during shutdown (updated={}, dbStatus={})",
                            workerId, updated, observedWorker != null ? observedWorker.getStatus() : "MISSING");
                    return;
                }
                String reason = describeSkippedHeartbeatReason(updated, observedWorker);
                log.warn("Skipped heartbeat update for worker {} (updated={}): {}", workerId, updated, reason);
                handleUnexpectedOffline(observedWorker != null ? observedWorker.getStatus() : null, updated);
                return;
            }
            Worker observedWorker = workerRepository.findById(workerId).orElse(null);
            currentStatus = observedWorker != null ? observedWorker.getStatus() : WorkerStatus.OFFLINE;
            if (currentStatus == WorkerStatus.OFFLINE) {
                if (stopping.get()) {
                    log.debug("Worker {} transitioned to OFFLINE during shutdown", workerId);
                    return;
                }
                log.warn("Worker {} status became OFFLINE after heartbeat update (updated={})", workerId, updated);
                handleUnexpectedOffline(WorkerStatus.OFFLINE, updated);
                return;
            }
            lastConfirmedHeartbeatAt.set(Instant.now());
            log.debug("Database heartbeat update succeeded for worker {} (updated={}, status={})",
                    workerId, updated, currentStatus);
        } catch (RuntimeException ex) {
            log.error("Database heartbeat update failed for worker {}: {}", workerId, ex.getMessage(), ex);
            throw ex;
        }
        writeRedisHeartbeatQuietly(currentStatus);
    }

    public void markDraining() {
        stopping.set(true);
        if (!registered.get()) {
            return;
        }
        Integer updated = txTemplate.execute(status -> workerRepository.markDraining(workerId));
        if (updated != null && updated > 0) {
            writeRedisHeartbeatQuietly(WorkerStatus.DRAINING);
            log.info("Worker {} transitioned to DRAINING", workerId);
        }
    }

    /**
     * Marks the worker OFFLINE only when active_jobs == 0.
     * Returns true if the worker is now OFFLINE, false if active jobs still remain.
     */
    public boolean markOfflineIfIdle() {
        stopping.set(true);
        if (!registered.get()) {
            return true;
        }
        Boolean transitioned = txTemplate.execute(status -> {
            Worker worker = workerRepository.lockById(workerId).orElse(null);
            if (worker == null) {
                return true;
            }
            if (worker.getActiveJobs() > 0) {
                return false;
            }
            workerRepository.markOffline(workerId);
            return true;
        });

        if (Boolean.TRUE.equals(transitioned)) {
            deleteRedisHeartbeatQuietly();
            log.info("Worker {} transitioned to OFFLINE", workerId);
            return true;
        }
        return false;
    }

    private void writeRedisHeartbeatQuietly(WorkerStatus status) {
        try {
            long ttlSeconds = properties.worker().heartbeatTtlSeconds();
            String payload = "{\"workerId\":\"" + workerId + "\",\"status\":\"" + status.name()
                    + "\",\"timestamp\":\"" + Instant.now() + "\"}";
            redisTemplate.opsForValue().set(
                    RedisKeys.workerHeartbeat(workerId),
                    payload,
                    Duration.ofSeconds(ttlSeconds)
            );
        } catch (Exception ex) {
            log.warn("Failed to write Redis heartbeat for worker {}: {}", workerId, ex.getMessage());
        }
    }

    private void deleteRedisHeartbeatQuietly() {
        try {
            redisTemplate.delete(RedisKeys.workerHeartbeat(workerId));
        } catch (Exception ex) {
            log.warn("Failed to delete Redis heartbeat for worker {}: {}", workerId, ex.getMessage());
        }
    }

    private static String describeSkippedHeartbeatReason(Integer updated, Worker observedWorker) {
        String statusLabel = observedWorker != null && observedWorker.getStatus() != null
                ? observedWorker.getStatus().name()
                : "MISSING";
        if (updated == null) {
            return "database transaction returned null row count (worker status=" + statusLabel + ")";
        }
        if (observedWorker == null) {
            return "0 rows updated (worker row missing from PostgreSQL)";
        }
        return "0 rows updated (worker status is " + statusLabel + "; only ACTIVE or DRAINING workers update heartbeats)";
    }

    private void handleUnexpectedOffline(WorkerStatus observedStatus, Integer updatedRows) {
        String statusLabel = observedStatus != null ? observedStatus.name() : "MISSING";
        offlineDetected.set(true);
        registered.set(false);
        log.error("Worker {} lost active PostgreSQL registration (dbStatus={}, updated={}); "
                        + "refusing in-place OFFLINE reactivation, halting new job claims, and initiating controlled shutdown",
                workerId, statusLabel, updatedRows);
        deleteRedisHeartbeatQuietly();
        if (offlineShutdownTriggered.compareAndSet(false, true)) {
            Thread shutdownThread = new Thread(() -> {
                try {
                    offlineShutdownAction.run();
                } catch (RuntimeException ex) {
                    log.error("Controlled shutdown after OFFLINE detection failed for worker {}: {}",
                            workerId, ex.getMessage(), ex);
                }
            }, "worker-offline-shutdown-" + workerId);
            shutdownThread.setDaemon(false);
            shutdownThread.start();
        }
    }

    private static void closeApplicationContext(ObjectProvider<ConfigurableApplicationContext> provider) {
        if (provider == null) {
            return;
        }
        ConfigurableApplicationContext context = provider.getIfAvailable();
        if (context != null && context.isActive()) {
            log.warn("Closing worker Spring ApplicationContext to allow clean orchestrator restart with a fresh worker identity");
            context.close();
        }
    }

    private static String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception ex) {
            return "worker-node";
        }
    }
}
