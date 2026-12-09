package com.runweave.worker.handler.webhook;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared bounded executor for HTTP webhook transport tasks.
 *
 * <p>Uses a zero-queue {@link SynchronousQueue} with {@link ThreadPoolExecutor.AbortPolicy}
 * so overload is rejected immediately without unbounded queuing or thread growth.
 */
public final class WebhookTransportExecutor implements AutoCloseable {

    public static final int DEFAULT_MAX_CONCURRENCY = 50;
    private static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);

    private final int maxConcurrency;
    private final ThreadPoolExecutor delegate;

    public WebhookTransportExecutor() {
        this(DEFAULT_MAX_CONCURRENCY);
    }

    public WebhookTransportExecutor(int maxConcurrency) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be >= 1");
        }
        this.maxConcurrency = maxConcurrency;
        AtomicInteger threadIds = new AtomicInteger(1);
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable, "runweave-webhook-transport-" + threadIds.getAndIncrement());
            thread.setDaemon(false);
            return thread;
        };
        this.delegate = new ThreadPoolExecutor(
                0,
                maxConcurrency,
                60L,
                TimeUnit.SECONDS,
                new SynchronousQueue<>(),
                threadFactory,
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    public <T> Future<T> submit(Callable<T> task) {
        Objects.requireNonNull(task, "task must not be null");
        try {
            return delegate.submit(task);
        } catch (RejectedExecutionException ex) {
            throw new WebhookTransportException(
                    WebhookTransportException.Kind.OVERLOADED,
                    "Webhook transport executor capacity exhausted",
                    ex);
        }
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public int getActiveCount() {
        return delegate.getActiveCount();
    }

    public int getPoolSize() {
        return delegate.getPoolSize();
    }

    public boolean shutdownAndAwait(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout must not be null");
        long timeoutMs = Math.max(1L, timeout.toMillis());
        delegate.shutdown();
        try {
            if (!delegate.awaitTermination(timeoutMs, TimeUnit.MILLISECONDS)) {
                delegate.shutdownNow();
                return delegate.awaitTermination(1_000L, TimeUnit.MILLISECONDS);
            }
            return true;
        } catch (InterruptedException ex) {
            delegate.shutdownNow();
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public void close() {
        shutdownAndAwait(DEFAULT_SHUTDOWN_TIMEOUT);
    }
}
