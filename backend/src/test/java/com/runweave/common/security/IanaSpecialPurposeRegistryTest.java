package com.runweave.common.security;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IanaSpecialPurposeRegistryTest {

    private final IanaSpecialPurposeRegistry registry = new IanaSpecialPurposeRegistry();

    @Test
    void recordsAuditableIanaMetadata() {
        assertThat(IanaSpecialPurposeRegistry.IANA_IPV4_LAST_UPDATED).isEqualTo("2025-10-09");
        assertThat(IanaSpecialPurposeRegistry.IANA_IPV6_LAST_UPDATED).isEqualTo("2025-10-09");
        assertThat(IanaSpecialPurposeRegistry.IPV4_CSV_SHA256).hasSize(64);
        assertThat(IanaSpecialPurposeRegistry.IPV6_CSV_SHA256).hasSize(64);
        assertThat(IanaSpecialPurposeRegistry.POLICY_VERSION).isNotBlank();
    }

    @Test
    void storedCsvSnapshotsMatchRecordedSha256Checksums() throws Exception {
        assertThat(sha256Resource("/security/iana/iana-ipv4-special-registry-1.csv"))
                .isEqualTo(IanaSpecialPurposeRegistry.IPV4_CSV_SHA256);
        assertThat(sha256Resource("/security/iana/iana-ipv6-special-registry-1.csv"))
                .isEqualTo(IanaSpecialPurposeRegistry.IPV6_CSV_SHA256);
    }

    private static String sha256Resource(String classpathLocation) throws Exception {
        try (InputStream is = IanaSpecialPurposeRegistryTest.class.getResourceAsStream(classpathLocation)) {
            assertThat(is).as("Missing classpath resource %s", classpathLocation).isNotNull();
            byte[] bytes = is.readAllBytes();
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return HexFormat.of().formatHex(digest);
        }
    }

    @Test
    void enforcesIpv4SpecialPurposeAndBroadBlocks() throws Exception {
        List<String> blocked = List.of(
                "0.0.0.0", "10.0.0.1", "100.64.0.1", "127.0.0.1",
                "169.254.169.254", "172.16.0.1", "172.31.255.254",
                "192.0.0.1", "192.0.0.9", // deliberate broad 192.0.0.0/24 block
                "192.0.2.1", "192.88.99.1", "192.168.1.1",
                "198.18.0.1", "198.51.100.1", "203.0.113.1",
                "224.0.0.1", "240.0.0.1", "255.255.255.255"
        );
        for (String ip : blocked) {
            assertThat(registry.isRestricted(InetAddress.getByName(ip)))
                    .as("Expected IPv4 %s to be restricted", ip)
                    .isTrue();
        }

        for (String pub : List.of("93.184.216.34", "1.1.1.1", "172.32.0.1", "100.128.0.1")) {
            assertThat(registry.isRestricted(InetAddress.getByName(pub)))
                    .as("Expected public IPv4 %s to be allowed", pub)
                    .isFalse();
        }
    }

    @Test
    void enforcesOrderedIpv6PolicyIncludingNat64SixToFourAndGlobalUnicast() throws Exception {
        // 1. IPv4-mapped IPv6 (rejected outright even for public IPv4)
        byte[] mappedPublic = new byte[16];
        mappedPublic[10] = (byte) 0xff;
        mappedPublic[11] = (byte) 0xff;
        mappedPublic[12] = 93;
        mappedPublic[13] = (byte) 184;
        mappedPublic[14] = (byte) 216;
        mappedPublic[15] = 34;
        assertThat(registry.isRestricted(Inet6Address.getByAddress("::ffff:93.184.216.34", mappedPublic, 0))).isTrue();

        // 2. IPv4-translated IPv6 (rejected outright)
        assertThat(registry.isRestricted(InetAddress.getByName("::ffff:0:93.184.216.34"))).isTrue();

        // 3. Local-use NAT64 64:ff9b:1::/48 (rejected outright)
        assertThat(registry.isRestricted(InetAddress.getByName("64:ff9b:1::5db8:d822"))).isTrue();

        // 4. Well-known NAT64 64:ff9b::/96 (embedded IPv4 validated)
        assertThat(registry.isRestricted(InetAddress.getByName("64:ff9b::10.0.0.1"))).isTrue();
        assertThat(registry.isRestricted(InetAddress.getByName("64:ff9b::93.184.216.34"))).isFalse();

        // 5. 6to4 2002::/16 (embedded IPv4 validated)
        assertThat(registry.isRestricted(InetAddress.getByName("2002:7f00:0001::1"))).isTrue();
        assertThat(registry.isRestricted(InetAddress.getByName("2002:0a00:0001::1"))).isTrue();
        assertThat(registry.isRestricted(InetAddress.getByName("2002:5db8:d822::1"))).isFalse();

        // 6. Other IPv6 ranges & outside 2000::/3
        List<String> blockedV6 = List.of(
                "::", "::1", "100::1", "100:0:0:1::1",
                "2001::1", "2001:1::1", "2001:2::1", // deliberate broad 2001::/23 block
                "2001:db8::1", "3fff::1", "5f00::1",
                "fc00::1", "fd00::1", "fe80::1", "ff02::1",
                "4000::1" // outside 2000::/3
        );
        for (String ip6 : blockedV6) {
            assertThat(registry.isRestricted(InetAddress.getByName(ip6)))
                    .as("Expected IPv6 %s to be restricted", ip6)
                    .isTrue();
        }

        assertThat(registry.isRestricted(InetAddress.getByName("2606:2800:220:1:248:1893:25c8:1946"))).isFalse();
    }

    @Test
    void enforcesOperatorBlockedCidrsWithDenyWinsPrecedence() throws Exception {
        IanaSpecialPurposeRegistry custom = new IanaSpecialPurposeRegistry(
                List.of("198.51.100.0/24", "93.184.216.0/24", "2606:2800:220::/48"));
        assertThat(custom.isRestricted(InetAddress.getByName("93.184.216.34"))).isTrue();
        assertThat(custom.isRestricted(InetAddress.getByName("2606:2800:220:1::1"))).isTrue();
        assertThat(custom.isRestricted(InetAddress.getByName("1.1.1.1"))).isFalse();
    }
}
