package com.runweave.common.security;

import java.net.InetAddress;
import java.net.URI;
import java.util.List;
import java.util.Objects;

/**
 * Immutable validated webhook destination with canonical ASCII URI and pinned IP addresses.
 */
public record ValidatedWebhookTarget(
        URI canonicalUri,
        String asciiHost,
        int port,
        List<InetAddress> pinnedAddresses
) {

    public ValidatedWebhookTarget {
        Objects.requireNonNull(canonicalUri, "canonicalUri must not be null");
        if (asciiHost == null || asciiHost.isBlank()) {
            throw new IllegalArgumentException("asciiHost must not be blank");
        }
        if (port != 80 && port != 443) {
            throw new IllegalArgumentException("port must be 80 or 443");
        }
        Objects.requireNonNull(pinnedAddresses, "pinnedAddresses must not be null");
        if (pinnedAddresses.isEmpty()) {
            throw new IllegalArgumentException("pinnedAddresses must not be empty");
        }
        pinnedAddresses = List.copyOf(pinnedAddresses);
    }
}
