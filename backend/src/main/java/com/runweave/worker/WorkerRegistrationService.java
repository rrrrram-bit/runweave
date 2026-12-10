package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.redis.RedisKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.info.BuildProperties;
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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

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

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean registered = new AtomicBoolean(false);

    public WorkerRegistrationService(WorkerRepository workerRepository,
                                     StringRedisTemplate redisTemplate,
                                     RunWeaveProperties properties,
                                     PlatformTransactionManager transactionManager,
                                     ObjectProvider<BuildProperties> buildProperties) {
        this.workerRepository = workerRepository;
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.txTemplate = new TransactionTemplate(transactionManager);
        this.hostname = resolveHostname();
        this.workerId = this.hostname + "-worker-" + UUID.randomUUID();
        BuildProperties bp = buildProperties.getIfAvailable();
        this.appVersion = bp != null ? bp.getVersion() : "dev";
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

    @Override
    public void start() {
        if (running.compareAndSet(false, true)) {
            register();
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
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
        txTemplate.executeWithoutResult(status -> {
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
        });
        registered.set(true);
        writeRedisHeartbeatQuietly(WorkerStatus.ACTIVE);
        log.info("Registered worker {} (hostname={}, maxConcurrency={})",
                workerId, hostname, properties.worker().maxConcurrency());
    }

    @Scheduled(fixedDelayString = "${runweave.worker.heartbeat-interval-ms:10000}",
               initialDelayString = "${runweave.worker.heartbeat-initial-delay-ms:${runweave.worker.heartbeat-interval-ms:10000}}")
    public void sendHeartbeat() {
        if (!registered.get()) {
            return;
        }
        Integer updated = txTemplate.execute(status -> workerRepository.updateHeartbeat(workerId));
        if (updated == null || updated == 0) {
            return;
        }
        WorkerStatus currentStatus = workerRepository.findById(workerId)
                .map(Worker::getStatus)
                .orElse(WorkerStatus.OFFLINE);
        if (currentStatus != WorkerStatus.OFFLINE) {
            writeRedisHeartbeatQuietly(currentStatus);
        }
    }

    public void markDraining() {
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

    private static String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception ex) {
            return "worker-node";
        }
    }
}
