package com.runweave.common.security;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;

/**
 * Bounded DNS resolution abstraction for webhook destination validation.
 */
public interface DnsResolverGateway {

    List<InetAddress> resolveAll(String asciiHost, Duration timeout) throws UnknownHostException;
}
