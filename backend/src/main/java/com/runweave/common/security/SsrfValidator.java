package com.runweave.common.security;

import com.runweave.common.exception.BadRequestException;
import org.springframework.stereotype.Component;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;

@Component
public class SsrfValidator {

    public ValidatedTarget validateAndResolve(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new BadRequestException("ssrf-blocked", "Webhook URL must not be empty");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException ex) {
            throw new BadRequestException("ssrf-blocked", "Malformed webhook URL");
        }

        String scheme = uri.getScheme();
        if (scheme == null || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))) {
            throw new BadRequestException("ssrf-blocked", "Only http and https schemes are allowed");
        }

        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new BadRequestException("ssrf-blocked", "Webhook URL must contain a valid host");
        }

        InetAddress[] addresses;
        try {
            addresses = InetAddress.getAllByName(host);
        } catch (UnknownHostException ex) {
            throw new BadRequestException("ssrf-blocked", "Unable to resolve webhook host: " + host);
        }

        if (addresses.length == 0) {
            throw new BadRequestException("ssrf-blocked", "No IP addresses resolved for host: " + host);
        }

        List<InetAddress> validated = Arrays.stream(addresses)
                .peek(addr -> {
                    if (isRestrictedAddress(addr)) {
                        throw new BadRequestException("ssrf-blocked",
                                "Target webhook URL resolves to a restricted IP address");
                    }
                })
                .toList();

        int port = uri.getPort() != -1 ? uri.getPort() : (scheme.equalsIgnoreCase("https") ? 443 : 80);
        return new ValidatedTarget(uri, host, port, validated.getFirst());
    }

    public boolean isRestrictedAddress(InetAddress address) {
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }

        byte[] bytes = address.getAddress();
        if (address instanceof Inet4Address) {
            return isRestrictedIpv4(bytes);
        }
        if (address instanceof Inet6Address) {
            return isRestrictedIpv6(bytes);
        }
        return true;
    }

    private boolean isRestrictedIpv4(byte[] b) {
        int b0 = b[0] & 0xFF;
        int b1 = b[1] & 0xFF;
        // 0.0.0.0/8 (unspecified)
        if (b0 == 0) return true;
        // 10.0.0.0/8
        if (b0 == 10) return true;
        // 100.64.0.0/10 (CGNAT)
        if (b0 == 100 && (b1 >= 64 && b1 <= 127)) return true;
        // 127.0.0.0/8 (loopback)
        if (b0 == 127) return true;
        // 169.254.0.0/16 (link-local & cloud metadata 169.254.169.254)
        if (b0 == 169 && b1 == 254) return true;
        // 172.16.0.0/12
        if (b0 == 172 && (b1 >= 16 && b1 <= 31)) return true;
        // 192.168.0.0/16
        if (b0 == 192 && b1 == 168) return true;
        // 224.0.0.0/4 multicast & 240.0.0.0/4 reserved
        return b0 >= 224;
    }

    private boolean isRestrictedIpv6(byte[] b) {
        // Unique Local Addresses fc00::/7
        int firstByte = b[0] & 0xFF;
        if ((firstByte & 0xFE) == 0xFC) {
            return true;
        }
        // Link-local fe80::/10
        int secondByte = b[1] & 0xFF;
        if (firstByte == 0xFE && (secondByte & 0xC0) == 0x80) {
            return true;
        }
        // IPv4-mapped IPv6 ::ffff:0:0/96
        boolean isIpv4Mapped = true;
        for (int i = 0; i < 10; i++) {
            if (b[i] != 0) {
                isIpv4Mapped = false;
                break;
            }
        }
        if (isIpv4Mapped && (b[10] & 0xFF) == 0xFF && (b[11] & 0xFF) == 0xFF) {
            byte[] ipv4 = Arrays.copyOfRange(b, 12, 16);
            return isRestrictedIpv4(ipv4);
        }
        return false;
    }

    public record ValidatedTarget(URI uri, String host, int port, InetAddress pinnedAddress) {}
}
