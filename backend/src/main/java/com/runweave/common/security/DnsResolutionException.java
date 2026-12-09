package com.runweave.common.security;

import com.runweave.worker.handler.CancellationReason;

import java.net.UnknownHostException;
import java.util.Objects;

/**
 * Typed DNS resolution exception distinguishing cooperative execution cancellation
 * from transient and permanent DNS failures while remaining an {@link UnknownHostException}.
 */
public class DnsResolutionException extends UnknownHostException {

    public enum FailureReason {
        CANCELLED,
        TIMEOUT,
        SERVFAIL,
        NXDOMAIN,
        NODATA,
        INVALID_RESPONSE,
        CNAME_LOOP,
        ADDRESS_LIMIT_EXCEEDED,
        TEMPORARY_FAILURE
    }

    private final FailureReason failureReason;
    private final CancellationReason cancellationReason;

    public DnsResolutionException(FailureReason failureReason, String message) {
        this(failureReason, null, message, null);
    }

    public DnsResolutionException(FailureReason failureReason, String message, Throwable cause) {
        this(failureReason, null, message, cause);
    }

    public DnsResolutionException(
            FailureReason failureReason,
            CancellationReason cancellationReason,
            String message,
            Throwable cause) {
        super(message);
        this.failureReason = Objects.requireNonNull(failureReason, "failureReason must not be null");
        this.cancellationReason = cancellationReason;
        if (cause != null) {
            initCause(cause);
        }
    }

    public static DnsResolutionException cancelled(String host, CancellationReason reason) {
        return new DnsResolutionException(
                FailureReason.CANCELLED,
                reason,
                "DNS resolution cancelled for host: " + host,
                null);
    }

    public FailureReason getFailureReason() {
        return failureReason;
    }

    public CancellationReason getCancellationReason() {
        return cancellationReason;
    }

    public boolean isRetryable() {
        return failureReason == FailureReason.TIMEOUT
                || failureReason == FailureReason.SERVFAIL
                || failureReason == FailureReason.TEMPORARY_FAILURE;
    }
}
