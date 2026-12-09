package com.runweave.common.security;

import com.runweave.worker.handler.CancellationReason;

import java.util.Objects;

/**
 * Thrown when a webhook URL or resolved IP destination violates SSRF security policy
 * or fails DNS resolution.
 */
public class SsrfBlockedException extends RuntimeException {

    public enum Reason {
        POLICY_REJECTED,
        DNS_RESOLUTION_FAILED
    }

    private final Reason reason;
    private final DnsResolutionException.FailureReason dnsFailureReason;
    private final CancellationReason cancellationReason;

    public SsrfBlockedException(String message) {
        this(message, null, Reason.POLICY_REJECTED, null, null);
    }

    public SsrfBlockedException(String message, Throwable cause) {
        this(message, cause, Reason.POLICY_REJECTED, null, null);
    }

    public SsrfBlockedException(String message, DnsResolutionException cause) {
        this(
                message,
                Objects.requireNonNull(cause, "cause must not be null"),
                Reason.DNS_RESOLUTION_FAILED,
                cause.getFailureReason(),
                cause.getCancellationReason());
    }

    private SsrfBlockedException(
            String message,
            Throwable cause,
            Reason reason,
            DnsResolutionException.FailureReason dnsFailureReason,
            CancellationReason cancellationReason) {
        super(message, cause);
        this.reason = Objects.requireNonNull(reason, "reason must not be null");
        this.dnsFailureReason = dnsFailureReason;
        this.cancellationReason = cancellationReason;
    }

    public Reason getReason() {
        return reason;
    }

    public DnsResolutionException.FailureReason getDnsFailureReason() {
        return dnsFailureReason;
    }

    public CancellationReason getCancellationReason() {
        return cancellationReason;
    }

    public boolean isCancelled() {
        return reason == Reason.DNS_RESOLUTION_FAILED
                && dnsFailureReason == DnsResolutionException.FailureReason.CANCELLED;
    }

    public boolean isRetryableDnsFailure() {
        return reason == Reason.DNS_RESOLUTION_FAILED
                && dnsFailureReason != null
                && (dnsFailureReason == DnsResolutionException.FailureReason.TIMEOUT
                        || dnsFailureReason == DnsResolutionException.FailureReason.SERVFAIL
                        || dnsFailureReason == DnsResolutionException.FailureReason.TEMPORARY_FAILURE);
    }
}
