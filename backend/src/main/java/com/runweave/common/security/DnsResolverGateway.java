package com.runweave.common.security;

import com.runweave.worker.handler.ExecutionControl;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Bounded DNS resolution abstraction for webhook destination validation.
 */
@FunctionalInterface
public interface DnsResolverGateway {

    List<InetAddress> resolveAll(String asciiHost, Duration timeout) throws UnknownHostException;

    default List<InetAddress> resolveAll(
            String asciiHost,
            Duration timeout,
            ExecutionControl executionControl
    ) throws UnknownHostException, InterruptedException {
        Objects.requireNonNull(executionControl, "executionControl must not be null");
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("DNS resolution interrupted");
        }
        executionControl.isExpired();
        if (executionControl.isCancelled()) {
            throw DnsResolutionException.cancelled(asciiHost, executionControl.cancellationReason().orElse(null));
        }
        return resolveAll(asciiHost, timeout);
    }
}
