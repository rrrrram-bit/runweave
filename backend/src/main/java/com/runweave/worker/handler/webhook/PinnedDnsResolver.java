package com.runweave.worker.handler.webhook;

import org.apache.hc.client5.http.DnsResolver;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Per-execution {@link DnsResolver} pinned to the validated IP addresses from Stage 1.
 *
 * <p>Never performs live DNS queries or reverse DNS lookups, and rejects any host
 * other than the expected canonical ASCII hostname.
 */
public final class PinnedDnsResolver implements DnsResolver {

    private final String expectedCanonicalHost;
    private final InetAddress[] pinnedAddresses;

    public PinnedDnsResolver(String expectedCanonicalHost, List<InetAddress> pinnedAddresses) {
        if (expectedCanonicalHost == null || expectedCanonicalHost.isBlank()) {
            throw new IllegalArgumentException("expectedCanonicalHost must not be blank");
        }
        Objects.requireNonNull(pinnedAddresses, "pinnedAddresses must not be null");
        if (pinnedAddresses.isEmpty()) {
            throw new IllegalArgumentException("pinnedAddresses must not be empty");
        }
        InetAddress[] copy = new InetAddress[pinnedAddresses.size()];
        for (int i = 0; i < pinnedAddresses.size(); i++) {
            InetAddress addr = pinnedAddresses.get(i);
            if (addr == null) {
                throw new IllegalArgumentException("pinnedAddresses must not contain null entries");
            }
            copy[i] = addr;
        }
        this.expectedCanonicalHost = expectedCanonicalHost.trim().toLowerCase(Locale.ROOT);
        this.pinnedAddresses = copy;
    }

    @Override
    public InetAddress[] resolve(String host) throws UnknownHostException {
        if (!matchesExpectedHost(host)) {
            throw new UnknownHostException("Unexpected hostname lookup rejected");
        }
        return pinnedAddresses.clone();
    }

    @Override
    public String resolveCanonicalHostname(String host) throws UnknownHostException {
        if (!matchesExpectedHost(host)) {
            throw new UnknownHostException("Unexpected canonical hostname lookup rejected");
        }
        return expectedCanonicalHost;
    }

    private boolean matchesExpectedHost(String host) {
        if (host == null || host.isBlank()) {
            return false;
        }
        return expectedCanonicalHost.equals(host.trim().toLowerCase(Locale.ROOT));
    }
}
