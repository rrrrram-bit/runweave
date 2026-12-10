package com.runweave.worker.handler.webhook;

import com.runweave.worker.handler.ExecutionControl;
import org.apache.hc.client5.http.ConnectTimeoutException;
import org.apache.hc.client5.http.HttpHostConnectException;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.MessageConstraintException;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Executes validated {@link WebhookRequestSpec} requests over a per-execution hardened
 * HTTP client on a shared bounded {@link WebhookTransportExecutor}, with race-safe
 * {@link ExecutionControl} cancellation and strict deadline enforcement.
 */
public final class WebhookTransportClient {

    private final WebhookHttpClientFactory clientFactory;
    private final WebhookResponseReader responseReader;
    private final WebhookTransportExecutor transportExecutor;
    private final LifecycleProbe lifecycleProbe;

    public WebhookTransportClient(
            WebhookHttpClientFactory clientFactory,
            WebhookResponseReader responseReader,
            WebhookTransportExecutor transportExecutor) {
        this(clientFactory, responseReader, transportExecutor, LifecycleProbe.NOOP);
    }

    WebhookTransportClient(
            WebhookHttpClientFactory clientFactory,
            WebhookResponseReader responseReader,
            WebhookTransportExecutor transportExecutor,
            LifecycleProbe lifecycleProbe) {
        this.clientFactory = Objects.requireNonNull(clientFactory, "clientFactory must not be null");
        this.responseReader = Objects.requireNonNull(responseReader, "responseReader must not be null");
        this.transportExecutor = Objects.requireNonNull(transportExecutor, "transportExecutor must not be null");
        this.lifecycleProbe = Objects.requireNonNull(lifecycleProbe, "lifecycleProbe must not be null");
    }

    interface LifecycleProbe {
        LifecycleProbe NOOP = new LifecycleProbe() {};

        default void beforeClientPublish() {}

        default void afterClientPublish() {}

        default void beforeRequestPublish() {}

        default void afterRequestPublish() {}

        default void beforeFuturePublish() {}

        default void afterFuturePublish() {}
    }

    public WebhookTransportResponse execute(WebhookRequestSpec spec, ExecutionControl executionControl)
            throws InterruptedException {
        Objects.requireNonNull(spec, "spec must not be null");
        Objects.requireNonNull(executionControl, "executionControl must not be null");

        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Thread interrupted before webhook execution");
        }

        OptionalLong remainingOpt = executionControl.remainingNanos();
        if (executionControl.isCancelled()) {
            throw new WebhookTransportException(
                    WebhookTransportException.Kind.CANCELLED, "Webhook execution cancelled before start");
        }
        if (remainingOpt.isPresent() && remainingOpt.getAsLong() <= 0L) {
            throw new WebhookTransportException(
                    WebhookTransportException.Kind.TIMEOUT, "Execution deadline expired before webhook start");
        }

        long specTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(spec.timeoutMs());
        long effectiveTimeoutNanos = remainingOpt.isPresent()
                ? Math.min(specTimeoutNanos, remainingOpt.getAsLong())
                : specTimeoutNanos;
        int effectiveTimeoutMs = (int) Math.max(
                1L, Math.min(Integer.MAX_VALUE, TimeUnit.NANOSECONDS.toMillis(effectiveTimeoutNanos)));
        long effectiveDeadlineNanos = System.nanoTime() + effectiveTimeoutNanos;

        PinnedDnsResolver dnsResolver = new PinnedDnsResolver(
                spec.target().asciiHost(), spec.target().pinnedAddresses());

        AtomicReference<WebhookHttpClientFactory.ManagedWebhookClient> clientRef = new AtomicReference<>();
        AtomicReference<HttpUriRequestBase> requestRef = new AtomicReference<>();
        AtomicReference<Future<WebhookTransportResponse>> futureRef = new AtomicReference<>();
        AtomicReference<ClassicHttpResponse> responseRef = new AtomicReference<>();
        AtomicBoolean aborted = new AtomicBoolean(false);

        Runnable cleanupPublishedResources = () -> {
            Future<WebhookTransportResponse> activeFuture = futureRef.getAndSet(null);
            if (activeFuture != null) {
                activeFuture.cancel(true);
            }
            HttpUriRequestBase activeRequest = requestRef.getAndSet(null);
            if (activeRequest != null) {
                try {
                    activeRequest.cancel();
                } catch (RuntimeException ignored) {
                    // Best-effort abort
                }
                try {
                    activeRequest.abort();
                } catch (RuntimeException ignored) {
                    // Best-effort abort
                }
            }
            ClassicHttpResponse activeResponse = responseRef.getAndSet(null);
            if (activeResponse != null) {
                try {
                    activeResponse.close();
                } catch (IOException | RuntimeException ignored) {
                    // Best-effort close
                }
            }
            WebhookHttpClientFactory.ManagedWebhookClient activeClient = clientRef.getAndSet(null);
            if (activeClient != null) {
                try {
                    activeClient.closeImmediate();
                } catch (RuntimeException ignored) {
                    // Best-effort immediate close
                }
            }
        };

        Runnable abortAll = () -> {
            aborted.set(true);
            cleanupPublishedResources.run();
        };

        AutoCloseable cancelRegistration = executionControl.onCancel(abortAll);
        WebhookHttpClientFactory.ManagedWebhookClient localClient = null;
        Future<WebhookTransportResponse> localFuture = null;
        CountDownLatch startGate = new CountDownLatch(1);
        try {
            if (isAbortedOrCancelled(aborted, executionControl)) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.CANCELLED, "Webhook execution cancelled before client creation");
            }

            localClient = clientFactory.create(dnsResolver, effectiveTimeoutMs);
            lifecycleProbe.beforeClientPublish();
            clientRef.set(localClient);
            lifecycleProbe.afterClientPublish();
            if (isAbortedOrCancelled(aborted, executionControl)) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.CANCELLED, "Webhook execution cancelled after client creation");
            }

            HttpUriRequestBase request = buildHttpRequest(spec);
            lifecycleProbe.beforeRequestPublish();
            requestRef.set(request);
            lifecycleProbe.afterRequestPublish();
            if (isAbortedOrCancelled(aborted, executionControl)) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.CANCELLED, "Webhook execution cancelled before submission");
            }

            final WebhookHttpClientFactory.ManagedWebhookClient executionClient = localClient;
            final long startNanos = System.nanoTime();
            localFuture = transportExecutor.submit(() -> {
                try {
                    startGate.await();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    abortAll.run();
                    throw new WebhookTransportException(
                            WebhookTransportException.Kind.CANCELLED,
                            "Webhook execution interrupted before start",
                            ex);
                }
                if (isAbortedOrCancelled(aborted, executionControl) || Thread.currentThread().isInterrupted()) {
                    abortAll.run();
                    throw new WebhookTransportException(
                            WebhookTransportException.Kind.CANCELLED, "Webhook execution aborted before HTTP send");
                }
                try {
                    return executionClient.client().execute(request, response -> {
                        responseRef.set(response);
                        try {
                            if (isAbortedOrCancelled(aborted, executionControl)) {
                                abortAll.run();
                                throw new WebhookTransportException(
                                        WebhookTransportException.Kind.CANCELLED,
                                        "Webhook execution cancelled before response read");
                            }
                            return responseReader.read(response, startNanos);
                        } finally {
                            responseRef.getAndSet(null);
                        }
                    });
                } catch (WebhookTransportException ex) {
                    throw ex;
                } catch (Exception ex) {
                    if (aborted.get() && executionControl.isCancelled()) {
                        throw new WebhookTransportException(
                                WebhookTransportException.Kind.CANCELLED, "Webhook execution cancelled", ex);
                    }
                    throw classifyTransportFailure(ex);
                }
            });

            lifecycleProbe.beforeFuturePublish();
            futureRef.set(localFuture);
            lifecycleProbe.afterFuturePublish();
            if (aborted.get() || executionControl.isCancelled()) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.CANCELLED, "Webhook execution cancelled after submission");
            }

            long remainingWaitNanos = effectiveDeadlineNanos - System.nanoTime();
            if (executionControl.isExpired() || remainingWaitNanos <= 0L) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.TIMEOUT,
                        "Webhook HTTP request timed out after " + effectiveTimeoutMs + " ms");
            }

            startGate.countDown();

            try {
                return localFuture.get(remainingWaitNanos, TimeUnit.NANOSECONDS);
            } catch (TimeoutException ex) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.TIMEOUT,
                        "Webhook HTTP request timed out after " + effectiveTimeoutMs + " ms",
                        ex);
            } catch (CancellationException ex) {
                abortAll.run();
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.CANCELLED, "Webhook HTTP execution was cancelled", ex);
            } catch (InterruptedException ex) {
                abortAll.run();
                Thread.currentThread().interrupt();
                throw ex;
            } catch (ExecutionException ex) {
                Throwable cause = ex.getCause();
                if (aborted.get() && executionControl.isCancelled()) {
                    throw new WebhookTransportException(
                            WebhookTransportException.Kind.CANCELLED, "Webhook HTTP execution was cancelled", cause);
                }
                if (cause instanceof WebhookTransportException transportEx) {
                    throw transportEx;
                }
                if (cause instanceof Exception causeEx) {
                    throw classifyTransportFailure(causeEx);
                }
                throw new WebhookTransportException(
                        WebhookTransportException.Kind.IO_ERROR, "Webhook HTTP transport failed");
            }
        } finally {
            try {
                cancelRegistration.close();
            } catch (Exception ignored) {
                // Best-effort listener cleanup
            }
            cleanupPublishedResources.run();
            if (localFuture != null) {
                localFuture.cancel(true);
            }
            startGate.countDown();
            if (localClient != null) {
                try {
                    localClient.closeImmediate();
                } catch (RuntimeException ignored) {
                    // Idempotent safety close if an exception occurred before publication
                }
            }
        }
    }

    private static boolean isAbortedOrCancelled(AtomicBoolean aborted, ExecutionControl executionControl) {
        return aborted.get() || executionControl.isCancelled() || executionControl.isExpired();
    }

    private static HttpUriRequestBase buildHttpRequest(WebhookRequestSpec spec) {
        HttpUriRequestBase request = new HttpUriRequestBase(spec.method(), spec.target().canonicalUri());
        byte[] body = spec.body();
        boolean hasBody = body != null && body.length > 0;

        for (Map.Entry<String, String> header : spec.headers().entrySet()) {
            if (hasBody && "content-type".equalsIgnoreCase(header.getKey())) {
                continue;
            }
            request.addHeader(header.getKey(), header.getValue());
        }

        if (hasBody) {
            ContentType contentType = spec.contentType() != null
                    ? ContentType.parse(spec.contentType())
                    : ContentType.APPLICATION_OCTET_STREAM;
            request.setEntity(new ByteArrayEntity(body, contentType));
        }
        return request;
    }

    private static WebhookTransportException classifyTransportFailure(Exception ex) {
        if (ex instanceof WebhookTransportException transportEx) {
            return transportEx;
        }
        if (hasCause(ex, MessageConstraintException.class) || hasCause(ex, HttpException.class)) {
            return new WebhookTransportException(
                    WebhookTransportException.Kind.PROTOCOL_ERROR, "Webhook HTTP protocol violation");
        }
        if (hasCause(ex, SSLException.class)) {
            return new WebhookTransportException(
                    WebhookTransportException.Kind.TLS_FAILED, "Webhook TLS handshake or verification failed");
        }
        if (hasCause(ex, ConnectTimeoutException.class)
                || hasCause(ex, SocketTimeoutException.class)
                || hasCause(ex, InterruptedIOException.class)) {
            return new WebhookTransportException(
                    WebhookTransportException.Kind.TIMEOUT, "Webhook HTTP transport timed out");
        }
        if (hasCause(ex, HttpHostConnectException.class)
                || hasCause(ex, ConnectException.class)
                || hasCause(ex, NoRouteToHostException.class)
                || hasCause(ex, UnknownHostException.class)) {
            return new WebhookTransportException(
                    WebhookTransportException.Kind.CONNECT_FAILED, "Webhook TCP connection failed");
        }
        if (ex instanceof IOException) {
            return new WebhookTransportException(
                    WebhookTransportException.Kind.IO_ERROR, "Webhook HTTP I/O failure");
        }
        return new WebhookTransportException(
                WebhookTransportException.Kind.IO_ERROR, "Webhook HTTP transport failed");
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> targetType) {
        Throwable cursor = throwable;
        int depth = 0;
        while (cursor != null && depth < 16) {
            if (targetType.isInstance(cursor)) {
                return true;
            }
            cursor = cursor.getCause();
            depth++;
        }
        return false;
    }
}
