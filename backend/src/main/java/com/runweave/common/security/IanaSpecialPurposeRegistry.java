package com.runweave.common.security;

import org.springframework.stereotype.Component;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Auditable, versioned SSRF IP policy derived from the official IANA IPv4 and IPv6
 * Special-Purpose Address Registries, with deny-wins precedence and operator CIDR extensions.
 */
@Component
public class IanaSpecialPurposeRegistry {

    public static final String IPV4_SOURCE_URL =
            "https://www.iana.org/assignments/iana-ipv4-special-registry/iana-ipv4-special-registry-1.csv";
    public static final String IPV6_SOURCE_URL =
            "https://www.iana.org/assignments/iana-ipv6-special-registry/iana-ipv6-special-registry-1.csv";
    public static final String IANA_IPV4_LAST_UPDATED = "2025-10-09";
    public static final String IANA_IPV6_LAST_UPDATED = "2025-10-09";
    public static final String RETRIEVED_AT_UTC = "2026-12-08T14:21:08Z";
    public static final String IPV4_CSV_SHA256 =
            "cbc4b7653c8bc640ba1e8e5d4ebbf11e7c7a1d867e7f1593aad001d3f8632aac";
    public static final String IPV6_CSV_SHA256 =
            "bf56772aef97fbf9b4a27c98b8511f2bb1ba96da4b9ccc12ab203a2496faba66";
    public static final String POLICY_VERSION = "2025-10-09.1";

    private static final CidrBlock IPV4_MAPPED_IPV6 = CidrBlock.parse("::ffff:0:0/96", true);
    private static final CidrBlock IPV4_TRANSLATED_IPV6 = CidrBlock.parse("::ffff:0:0:0/96", true);
    private static final CidrBlock LOCAL_USE_NAT64 = CidrBlock.parse("64:ff9b:1::/48", true);
    private static final CidrBlock WELL_KNOWN_NAT64 = CidrBlock.parse("64:ff9b::/96", true);
    private static final CidrBlock SIX_TO_FOUR = CidrBlock.parse("2002::/16", true);
    private static final CidrBlock IPV6_GLOBAL_UNICAST = CidrBlock.parse("2000::/3", true);

    private static final List<CidrBlock> DEFAULT_IPV4_DENY = List.of(
            CidrBlock.parse("0.0.0.0/8", false),
            CidrBlock.parse("10.0.0.0/8", false),
            CidrBlock.parse("100.64.0.0/10", false),
            CidrBlock.parse("127.0.0.0/8", false),
            CidrBlock.parse("169.254.0.0/16", false),
            CidrBlock.parse("172.16.0.0/12", false),
            // Deliberate broad conservative block (includes narrow globally-reachable sub-allocations)
            CidrBlock.parse("192.0.0.0/24", false),
            CidrBlock.parse("192.0.2.0/24", false),
            CidrBlock.parse("192.88.99.0/24", false),
            CidrBlock.parse("192.168.0.0/16", false),
            CidrBlock.parse("198.18.0.0/15", false),
            CidrBlock.parse("198.51.100.0/24", false),
            CidrBlock.parse("203.0.113.0/24", false),
            CidrBlock.parse("224.0.0.0/4", false),
            CidrBlock.parse("240.0.0.0/4", false)
    );

    private static final List<CidrBlock> DEFAULT_IPV6_DENY = List.of(
            CidrBlock.parse("::/128", true),
            CidrBlock.parse("::1/128", true),
            CidrBlock.parse("100::/64", true),
            CidrBlock.parse("100:0:0:1::/64", true),
            // Deliberate broad conservative block (includes Teredo and narrow IETF protocol sub-allocations)
            CidrBlock.parse("2001::/23", true),
            CidrBlock.parse("2001:db8::/32", true),
            CidrBlock.parse("3fff::/20", true),
            CidrBlock.parse("5f00::/16", true),
            CidrBlock.parse("fc00::/7", true),
            CidrBlock.parse("fe80::/10", true),
            CidrBlock.parse("ff00::/8", true)
    );

    private final List<CidrBlock> ipv4DenyBlocks;
    private final List<CidrBlock> ipv6DenyBlocks;

    public IanaSpecialPurposeRegistry() {
        this(List.of());
    }

    public IanaSpecialPurposeRegistry(List<String> operatorBlockedCidrs) {
        List<CidrBlock> v4 = new ArrayList<>(DEFAULT_IPV4_DENY);
        List<CidrBlock> v6 = new ArrayList<>(DEFAULT_IPV6_DENY);
        if (operatorBlockedCidrs != null) {
            for (String cidr : operatorBlockedCidrs) {
                if (cidr == null || cidr.isBlank()) {
                    continue;
                }
                CidrBlock parsed = CidrBlock.parseAuto(cidr.trim());
                if (parsed.ipv6()) {
                    v6.add(parsed);
                } else {
                    v4.add(parsed);
                }
            }
        }
        this.ipv4DenyBlocks = List.copyOf(v4);
        this.ipv6DenyBlocks = List.copyOf(v6);
    }

    public boolean isRestricted(InetAddress address) {
        if (address == null) {
            return true;
        }
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }
        byte[] bytes = address.getAddress();
        if (address instanceof Inet4Address && bytes.length == 4) {
            return isRestrictedIpv4Bytes(bytes);
        }
        if (address instanceof Inet6Address && bytes.length == 16) {
            return isRestrictedIpv6Bytes(bytes);
        }
        return true;
    }

    private boolean isRestrictedIpv4Bytes(byte[] b) {
        for (CidrBlock block : ipv4DenyBlocks) {
            if (block.matches(b)) {
                return true;
            }
        }
        return false;
    }

    private boolean isRestrictedIpv6Bytes(byte[] b) {
        // 1. Reject IPv4-mapped IPv6 outright
        if (IPV4_MAPPED_IPV6.matches(b)) {
            return true;
        }
        // 2. Reject IPv4-translated IPv6 outright
        if (IPV4_TRANSLATED_IPV6.matches(b)) {
            return true;
        }
        // 3. Reject local-use NAT64 outright
        if (LOCAL_USE_NAT64.matches(b)) {
            return true;
        }
        // 4. Well-known NAT64: validate embedded IPv4 (bytes 12..15)
        if (WELL_KNOWN_NAT64.matches(b)) {
            return isRestrictedIpv4Bytes(Arrays.copyOfRange(b, 12, 16));
        }
        // 5. 6to4 (IANA Globally Reachable = N/A special case): validate embedded IPv4 (bytes 2..5)
        if (SIX_TO_FOUR.matches(b)) {
            return isRestrictedIpv4Bytes(Arrays.copyOfRange(b, 2, 6));
        }
        // 6. All other IPv6: require 2000::/3 global unicast AND deny-wins check against all restricted prefixes
        if (!IPV6_GLOBAL_UNICAST.matches(b)) {
            return true;
        }
        for (CidrBlock block : ipv6DenyBlocks) {
            if (block.matches(b)) {
                return true;
            }
        }
        return false;
    }

    record CidrBlock(byte[] network, int prefixLength, boolean ipv6) {

        static CidrBlock parseAuto(String cidr) {
            boolean isV6 = cidr.contains(":");
            return parse(cidr, isV6);
        }

        static CidrBlock parse(String cidr, boolean expectIpv6) {
            Objects.requireNonNull(cidr, "cidr must not be null");
            int slash = cidr.indexOf('/');
            if (slash <= 0 || slash == cidr.length() - 1) {
                throw new IllegalArgumentException("Invalid CIDR: " + cidr);
            }
            String addrPart = cidr.substring(0, slash);
            int prefixLen = Integer.parseInt(cidr.substring(slash + 1));
            int maxBits = expectIpv6 ? 128 : 32;
            if (prefixLen < 0 || prefixLen > maxBits) {
                throw new IllegalArgumentException("Invalid CIDR prefix length in: " + cidr);
            }
            try {
                InetAddress addr = InetAddress.getByName(addrPart);
                byte[] bytes = addr.getAddress();
                if (expectIpv6 && bytes.length == 4) {
                    // InetAddress converts ::ffff:0:0 to 4-byte IPv4; preserve 16-byte ::ffff:0:0 for IPv4-mapped match
                    if (addrPart.toLowerCase().startsWith("::ffff:")) {
                        bytes = new byte[16];
                        bytes[10] = (byte) 0xff;
                        bytes[11] = (byte) 0xff;
                        System.arraycopy(addr.getAddress(), 0, bytes, 12, 4);
                    } else {
                        throw new IllegalArgumentException("Expected IPv6 CIDR but got IPv4: " + cidr);
                    }
                }
                if (!expectIpv6 && bytes.length != 4) {
                    throw new IllegalArgumentException("Expected IPv4 CIDR but got IPv6: " + cidr);
                }
                return new CidrBlock(bytes, prefixLen, expectIpv6);
            } catch (UnknownHostException e) {
                throw new IllegalArgumentException("Invalid CIDR address: " + cidr, e);
            }
        }

        boolean matches(byte[] candidate) {
            int fullBytes = prefixLength / 8;
            int remainingBits = prefixLength % 8;
            for (int i = 0; i < fullBytes; i++) {
                if (candidate[i] != network[i]) {
                    return false;
                }
            }
            if (remainingBits > 0) {
                int mask = (0xFF << (8 - remainingBits)) & 0xFF;
                return (candidate[fullBytes] & mask) == (network[fullBytes] & mask);
            }
            return true;
        }
    }
}
