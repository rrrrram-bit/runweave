package com.runweave.common.security;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.exception.RateLimitExceededException;
import com.runweave.common.exception.ServiceUnavailableException;
import com.runweave.common.redis.RedisKeys;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.regex.Pattern;

@Service
@Profile({"api", "all"})
public class RateLimiterService {

    private static final Logger log = LoggerFactory.getLogger(RateLimiterService.class);
    private static final Pattern STRICT_IPV4_LITERAL_PATTERN = Pattern.compile(
            "^(?:0|[1-9]\\d{0,2})(?:\\.(?:0|[1-9]\\d{0,2})){3}$"
    );
    private static final Pattern IPV6_LITERAL_CHARS_PATTERN = Pattern.compile("^[0-9a-fA-F:.]+$");

    private static final DefaultRedisScript<Long> INCREMENT_WITH_EXPIRY_SCRIPT = new DefaultRedisScript<>("""
            local current = redis.call('INCR', KEYS[1])
            if current == 1 then
                redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
            end
            return current
            """, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final RunWeaveProperties properties;
    private final List<CidrMatcher> trustedProxyMatchers;

    public RateLimiterService(StringRedisTemplate redisTemplate, RunWeaveProperties properties) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.trustedProxyMatchers = properties.rateLimit().effectiveTrustedProxyCidrs().stream()
                .filter(cidr -> cidr != null && !cidr.isBlank())
                .map(CidrMatcher::parse)
                .toList();
    }

    public void checkAuthLimit(String bucket,
                               RunWeaveProperties.RateLimitProperties.LimitPolicy policy,
                               HttpServletRequest request) {
        String clientIp = resolveClientIp(request);
        checkLimit(bucket, "ip:" + clientIp, policy, true);
    }

    public void checkUserLimit(String bucket,
                               RunWeaveProperties.RateLimitProperties.LimitPolicy policy,
                               String userId) {
        checkLimit(bucket, "user:" + userId, policy, false);
    }

    public void checkLimit(String bucket,
                           String identifier,
                           RunWeaveProperties.RateLimitProperties.LimitPolicy policy,
                           boolean failClosed) {
        String key = RedisKeys.rateLimit(bucket, identifier);
        long windowMs = policy.windowSeconds() * 1000L;
        Long count;
        try {
            count = redisTemplate.execute(
                    INCREMENT_WITH_EXPIRY_SCRIPT,
                    List.of(key),
                    String.valueOf(windowMs)
            );
        } catch (Exception ex) {
            if (failClosed) {
                log.error("Rate limiter unavailable for sensitive bucket '{}', failing closed", bucket, ex);
                throw new ServiceUnavailableException("Rate limiting service temporarily unavailable");
            }
            log.warn("Rate limiter unavailable for bucket '{}', failing open", bucket);
            return;
        }

        if (count != null && count > policy.maxRequests()) {
            throw new RateLimitExceededException(
                    "Rate limit exceeded for " + bucket + ". Try again later.",
                    policy.windowSeconds()
            );
        }
    }

    public String resolveClientIp(HttpServletRequest request) {
        String rawRemoteAddr = request.getRemoteAddr();
        String remoteAddr = normalizeIpLiteral(rawRemoteAddr);
        if (properties.rateLimit().trustForwardedHeaders() && isTrustedProxy(remoteAddr)) {
            // Only inspect the rightmost entry appended by the trusted reverse proxy.
            // Never fall back to earlier client-controlled entries when the rightmost entry is invalid.
            String forwarded = request.getHeader("X-Forwarded-For");
            if (forwarded != null && !forwarded.isBlank()) {
                int lastComma = forwarded.lastIndexOf(',');
                String rightmost = lastComma >= 0 ? forwarded.substring(lastComma + 1) : forwarded;
                String normalized = normalizeIpLiteral(rightmost);
                if (normalized != null) {
                    return normalized;
                }
            }
            String realIp = normalizeIpLiteral(request.getHeader("X-Real-IP"));
            if (realIp != null) {
                return realIp;
            }
        }
        if (remoteAddr != null) {
            return remoteAddr;
        }
        return rawRemoteAddr != null && !rawRemoteAddr.isBlank()
                ? rawRemoteAddr.trim()
                : "unknown";
    }

    private boolean isTrustedProxy(String normalizedRemoteAddr) {
        if (normalizedRemoteAddr == null || trustedProxyMatchers.isEmpty()) {
            return false;
        }
        try {
            InetAddress remote = InetAddress.getByName(normalizedRemoteAddr);
            for (CidrMatcher matcher : trustedProxyMatchers) {
                if (matcher.matches(remote)) {
                    return true;
                }
            }
            return false;
        } catch (UnknownHostException ex) {
            return false;
        }
    }

    private record CidrMatcher(byte[] networkBytes, int prefixLength) {

        static CidrMatcher parse(String rawCidr) {
            String trimmed = rawCidr.trim();
            int slash = trimmed.indexOf('/');
            String ipPart = slash >= 0 ? trimmed.substring(0, slash).trim() : trimmed;
            String normalizedIp = normalizeIpLiteral(ipPart);
            if (normalizedIp == null) {
                throw new IllegalArgumentException("Invalid trusted proxy IP/CIDR: " + rawCidr);
            }
            try {
                InetAddress addr = InetAddress.getByName(normalizedIp);
                byte[] bytes = addr.getAddress();
                int maxBits = bytes.length * 8;
                int prefix = slash >= 0 ? Integer.parseInt(trimmed.substring(slash + 1).trim()) : maxBits;
                if (prefix < 0 || prefix > maxBits) {
                    throw new IllegalArgumentException("Invalid CIDR prefix length in trusted proxy: " + rawCidr);
                }
                return new CidrMatcher(bytes, prefix);
            } catch (UnknownHostException | NumberFormatException ex) {
                throw new IllegalArgumentException("Invalid trusted proxy IP/CIDR: " + rawCidr, ex);
            }
        }

        boolean matches(InetAddress candidate) {
            byte[] candidateBytes = candidate.getAddress();
            if (candidateBytes.length != networkBytes.length) {
                return false;
            }
            int fullBytes = prefixLength / 8;
            for (int i = 0; i < fullBytes; i++) {
                if (candidateBytes[i] != networkBytes[i]) {
                    return false;
                }
            }
            int remainingBits = prefixLength % 8;
            if (remainingBits == 0) {
                return true;
            }
            int mask = (0xFF << (8 - remainingBits)) & 0xFF;
            return (candidateBytes[fullBytes] & mask) == (networkBytes[fullBytes] & mask);
        }
    }

    private static String normalizeIpLiteral(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return null;
        }

        // Bracketed IPv6 literal with optional :port, e.g. [::1] or [2001:db8::1]:8443
        if (trimmed.startsWith("[")) {
            int closeIdx = trimmed.indexOf(']');
            if (closeIdx <= 1) {
                return null;
            }
            String literal = trimmed.substring(1, closeIdx);
            String suffix = trimmed.substring(closeIdx + 1);
            if (!suffix.isEmpty()) {
                if (!suffix.startsWith(":") || !isValidPort(suffix.substring(1))) {
                    return null;
                }
            }
            return parseIpv6Literal(literal);
        }

        if (trimmed.indexOf(']') >= 0 || trimmed.indexOf('%') >= 0) {
            return null;
        }

        int firstColon = trimmed.indexOf(':');
        if (firstColon < 0) {
            return parseStrictIpv4Literal(trimmed);
        }

        // Multiple colons -> unbracketed IPv6 (never strip :port from unbracketed IPv6 as it is ambiguous)
        if (trimmed.indexOf(':', firstColon + 1) >= 0) {
            return parseIpv6Literal(trimmed);
        }

        // Single colon -> unambiguous IPv4:port
        String ipv4Part = trimmed.substring(0, firstColon);
        String portPart = trimmed.substring(firstColon + 1);
        if (!isValidPort(portPart)) {
            return null;
        }
        return parseStrictIpv4Literal(ipv4Part);
    }

    private static boolean isValidPort(String portStr) {
        if (portStr.isEmpty() || portStr.length() > 5) {
            return false;
        }
        for (int i = 0; i < portStr.length(); i++) {
            if (!Character.isDigit(portStr.charAt(i))) {
                return false;
            }
        }
        int port = Integer.parseInt(portStr);
        return port >= 1 && port <= 65535;
    }

    private static String parseStrictIpv4Literal(String candidate) {
        if (!STRICT_IPV4_LITERAL_PATTERN.matcher(candidate).matches()) {
            return null;
        }
        String[] octets = candidate.split("\\.");
        byte[] bytes = new byte[4];
        for (int i = 0; i < 4; i++) {
            int val = Integer.parseInt(octets[i]);
            if (val < 0 || val > 255) {
                return null;
            }
            bytes[i] = (byte) val;
        }
        try {
            return InetAddress.getByAddress(bytes).getHostAddress();
        } catch (UnknownHostException ex) {
            return null;
        }
    }

    private static String parseIpv6Literal(String candidate) {
        if (candidate.indexOf(':') < 0 || candidate.indexOf('%') >= 0
                || !IPV6_LITERAL_CHARS_PATTERN.matcher(candidate).matches()) {
            return null;
        }
        try {
            return InetAddress.getByName("[" + candidate + "]").getHostAddress();
        } catch (UnknownHostException ex) {
            return null;
        }
    }
}
