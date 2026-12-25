package com.runweave.worker;

import com.runweave.common.redis.RedisKeys;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Worker-profile Redis Pub/Sub subscriber that receives best-effort wake-up signals on
 * {@link RedisKeys#WORKER_WAKEUP_CHANNEL} and forwards them to {@link WorkerPoller#signalWakeup()}.
 *
 * <p>Redis unavailability at startup or during runtime never fails worker startup or execution:
 * subscription recovery proceeds asynchronously in the background while {@link WorkerPoller}
 * continues polling PostgreSQL at its fallback interval.</p>
 */
@Component
@Profile({"worker", "all"})
@ConditionalOnProperty(name = "runweave.worker.wakeup-enabled", havingValue = "true", matchIfMissing = true)
public class WorkerWakeupSubscriber implements SmartLifecycle, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(WorkerWakeupSubscriber.class);
    public static final int LIFECYCLE_PHASE = WorkerPoller.LIFECYCLE_PHASE + 5;
    private static final long RECOVERY_INTERVAL_MS = 2_000L;

    private final WorkerPoller workerPoller;
    private final RedisMessageListenerContainer container;
    private final ExecutorService listenerExecutor;
    private final ScheduledExecutorService recoveryExecutor;
    private final Counter wakeupReceivedCounter;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean destroyed = new AtomicBoolean(false);
    private final Object lifecycleLock = new Object();
    private ScheduledFuture<?> recoveryFuture;

    @Autowired
    public WorkerWakeupSubscriber(RedisConnectionFactory connectionFactory,
                                  WorkerPoller workerPoller,
                                  MeterRegistry meterRegistry) {
        Objects.requireNonNull(connectionFactory, "connectionFactory must not be null");
        this.workerPoller = Objects.requireNonNull(workerPoller, "workerPoller must not be null");
        Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.wakeupReceivedCounter = Counter.builder("runweave.worker.wakeup.received")
                .description("Best-effort worker wake-up notifications received from Redis Pub/Sub")
                .register(meterRegistry);

        this.listenerExecutor = Executors.newCachedThreadPool(runnable -> {
            Thread t = new Thread(runnable, "worker-wakeup-sub");
            t.setDaemon(true);
            return t;
        });
        this.recoveryExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread t = new Thread(runnable, "worker-wakeup-recovery");
            t.setDaemon(true);
            return t;
        });

        this.container = new RedisMessageListenerContainer();
        this.container.setConnectionFactory(connectionFactory);
        this.container.setTaskExecutor(this.listenerExecutor);
        this.container.setSubscriptionExecutor(this.listenerExecutor);
        this.container.setRecoveryInterval(RECOVERY_INTERVAL_MS);
        this.container.setMaxSubscriptionRegistrationWaitingTime(250L);
        this.container.setErrorHandler(ex ->
                log.warn("Redis wake-up subscriber error (fallback polling active): {}", ex.getMessage()));
        this.container.addMessageListener(
                (message, pattern) -> onWakeupMessage(),
                ChannelTopic.of(RedisKeys.WORKER_WAKEUP_CHANNEL));
        this.container.afterPropertiesSet();
    }

    WorkerWakeupSubscriber(RedisConnectionFactory connectionFactory, WorkerPoller workerPoller) {
        this(connectionFactory, workerPoller, new SimpleMeterRegistry());
    }

    void onWakeupMessage() {
        wakeupReceivedCounter.increment();
        workerPoller.signalWakeup();
    }

    public boolean isListening() {
        return container.isListening();
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        synchronized (lifecycleLock) {
            if (destroyed.get()) {
                running.set(false);
                return;
            }
            try {
                container.start();
                if (container.isListening()) {
                    log.info("WorkerWakeupSubscriber subscribed to Redis channel {}", RedisKeys.WORKER_WAKEUP_CHANNEL);
                } else {
                    log.warn("Redis wake-up subscriber started but is not yet listening; scheduling background recovery");
                    scheduleStartupRecoveryLocked();
                }
            } catch (RuntimeException ex) {
                log.warn("Failed to start Redis wake-up subscriber (fallback polling active; scheduling recovery): {}",
                        ex.getMessage());
                scheduleStartupRecoveryLocked();
            }
        }
    }

    private void scheduleStartupRecoveryLocked() {
        if (destroyed.get() || !running.get()) {
            return;
        }
        if (recoveryFuture != null && !recoveryFuture.isDone()) {
            return;
        }
        recoveryFuture = recoveryExecutor.scheduleWithFixedDelay(
                this::attemptStartupRecovery,
                RECOVERY_INTERVAL_MS,
                RECOVERY_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }

    private void cancelRecoveryTaskLocked() {
        if (recoveryFuture != null) {
            recoveryFuture.cancel(false);
            recoveryFuture = null;
        }
    }

    private void attemptStartupRecovery() {
        synchronized (lifecycleLock) {
            if (!running.get() || destroyed.get()) {
                cancelRecoveryTaskLocked();
                return;
            }
            if (container.isListening()) {
                cancelRecoveryTaskLocked();
                return;
            }
            try {
                // Reset internal `started` flag when an initial start() threw before finishing lazyListen()
                container.stop();
            } catch (RuntimeException ex) {
                log.debug("Ignoring stop error during Redis wake-up recovery reset: {}", ex.getMessage());
            }
            try {
                container.start();
                if (container.isListening()) {
                    log.info("WorkerWakeupSubscriber recovered and subscribed to Redis channel {}",
                            RedisKeys.WORKER_WAKEUP_CHANNEL);
                    cancelRecoveryTaskLocked();
                }
            } catch (RuntimeException ex) {
                log.debug("Redis wake-up subscriber recovery attempt failed (fallback polling active): {}",
                        ex.getMessage());
            }
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        synchronized (lifecycleLock) {
            cancelRecoveryTaskLocked();
            try {
                container.stop();
            } catch (RuntimeException ex) {
                log.debug("Ignoring error stopping Redis wake-up container: {}", ex.getMessage());
            }
        }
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

    @Override
    public void destroy() {
        if (!destroyed.compareAndSet(false, true)) {
            return;
        }
        stop();
        recoveryExecutor.shutdownNow();
        try {
            container.destroy();
        } catch (Exception ex) {
            log.debug("Ignoring error destroying Redis wake-up container: {}", ex.getMessage());
        }
        listenerExecutor.shutdownNow();
        try {
            recoveryExecutor.awaitTermination(1, TimeUnit.SECONDS);
            listenerExecutor.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
