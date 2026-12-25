package com.runweave.common.security;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.exception.RateLimitExceededException;
import com.runweave.common.exception.ServiceUnavailableException;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RateLimiterServiceTest {

    private StringRedisTemplate redisTemplate;
    private RateLimiterService rateLimiterService;
    private RunWeaveProperties properties;

    @BeforeEach
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        properties = new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(10, 250, 10000, 30, 15000, 60000),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 50),
                new RunWeaveProperties.RetryProperties(300000),
                new RunWeaveProperties.RateLimitProperties(
                        false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60)
                )
        );
        rateLimiterService = new RateLimiterService(redisTemplate, properties);
    }

    @Test
    @SuppressWarnings("unchecked")
    void throws429WhenLimitExceeded() {
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getRemoteAddr()).thenReturn("203.0.113.10");
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any())).thenReturn(6L);

        assertThatThrownBy(() -> rateLimiterService.checkAuthLimit(
                "auth_register", properties.rateLimit().register(), req))
                .isInstanceOf(RateLimitExceededException.class);
    }

    @Test
    void ignoresSpoofedXForwardedForWhenUntrusted() {
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getRemoteAddr()).thenReturn("198.51.100.7");
        when(req.getHeader("X-Forwarded-For")).thenReturn("127.0.0.1");

        assertThat(rateLimiterService.resolveClientIp(req)).isEqualTo("198.51.100.7");
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsClosedOnAuthWhenRedisDown() {
        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getRemoteAddr()).thenReturn("203.0.113.10");
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any()))
                .thenThrow(new RedisConnectionFailureException("Redis down"));

        assertThatThrownBy(() -> rateLimiterService.checkAuthLimit(
                "auth_login", properties.rateLimit().login(), req))
                .isInstanceOf(ServiceUnavailableException.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsOpenOnJobCreateWhenRedisDown() {
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any()))
                .thenThrow(new RedisConnectionFailureException("Redis down"));

        assertThatCode(() -> rateLimiterService.checkUserLimit(
                "job_create", properties.rateLimit().jobCreate(), "user-123"))
                .doesNotThrowAnyException();
    }

    @Test
    void usesRightmostValidIpFromXForwardedForWhenTrustedToPreventSpoofing() {
        RunWeaveProperties trustedProps = new RunWeaveProperties(
                properties.jwt(),
                properties.worker(),
                properties.scheduler(),
                properties.retry(),
                new RunWeaveProperties.RateLimitProperties(
                        true,
                        properties.rateLimit().register(),
                        properties.rateLimit().login(),
                        properties.rateLimit().refresh(),
                        properties.rateLimit().jobCreate()
                )
        );
        RateLimiterService trustedLimiter = new RateLimiterService(redisTemplate, trustedProps);

        HttpServletRequest req = mock(HttpServletRequest.class);
        when(req.getRemoteAddr()).thenReturn("172.18.0.5");
        when(req.getHeader("X-Forwarded-For")).thenReturn("10.0.0.1, spoofed-host, 198.51.100.42");

        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("198.51.100.42");

        // Invalid rightmost X-Forwarded-For (e.g. "unknown" or malformed) must NEVER fall back left to spoofed client IPs
        when(req.getHeader("X-Forwarded-For")).thenReturn("203.0.113.55, unknown");
        when(req.getHeader("X-Real-IP")).thenReturn(null);
        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("172.18.0.5");

        when(req.getHeader("X-Forwarded-For")).thenReturn("203.0.113.55, malformed-entry");
        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("172.18.0.5");

        // Valid X-Real-IP acts as proxy-set fallback when X-Forwarded-For rightmost is invalid
        when(req.getHeader("X-Forwarded-For")).thenReturn("not-an-ip, bad:key:value");
        when(req.getHeader("X-Real-IP")).thenReturn("203.0.113.9");
        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("203.0.113.9");

        // IPv4 with valid port and bracketed/unbracketed IPv6 canonicalization
        when(req.getHeader("X-Forwarded-For")).thenReturn("10.0.0.1, 198.51.100.77:54321");
        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("198.51.100.77");

        when(req.getHeader("X-Forwarded-For")).thenReturn("10.0.0.1, 2001:0db8::0001");
        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("2001:db8:0:0:0:0:0:1");

        when(req.getHeader("X-Forwarded-For")).thenReturn("10.0.0.1, [2001:0db8::0002]:8443");
        assertThat(trustedLimiter.resolveClientIp(req)).isEqualTo("2001:db8:0:0:0:0:0:2");

        // Invalid ports, octal-style leading zeros, and zone IDs in rightmost entry fall back without using left entry
        when(req.getHeader("X-Real-IP")).thenReturn(null);
        for (String badRightmost : List.of(
                "203.0.113.55, 198.51.100.77:99999",
                "203.0.113.55, 198.51.100.77:0",
                "203.0.113.55, 0177.0.0.1",
                "203.0.113.55, [2001:db8::1]:abc",
                "203.0.113.55, [fe80::1%eth0]"
        )) {
            when(req.getHeader("X-Forwarded-For")).thenReturn(badRightmost);
            assertThat(trustedLimiter.resolveClientIp(req))
                    .as("Must ignore spoofed left entry when rightmost invalid: %s", badRightmost)
                    .isEqualTo("172.18.0.5");
        }
    }

    @Test
    void ignoresForwardedHeadersFromUntrustedProxyPeerEvenWhenEnabled() {
        RunWeaveProperties trustedProps = new RunWeaveProperties(
                properties.jwt(),
                properties.worker(),
                properties.scheduler(),
                properties.retry(),
                new RunWeaveProperties.RateLimitProperties(
                        true,
                        properties.rateLimit().register(),
                        properties.rateLimit().login(),
                        properties.rateLimit().refresh(),
                        properties.rateLimit().jobCreate(),
                        properties.rateLimit().effectiveScheduleCreate(),
                        List.of("172.18.0.0/24", "::1/128")
                )
        );
        RateLimiterService trustedLimiter = new RateLimiterService(redisTemplate, trustedProps);

        // Public/untrusted direct peer attempting to spoof X-Forwarded-For & X-Real-IP
        HttpServletRequest untrustedReq = mock(HttpServletRequest.class);
        when(untrustedReq.getRemoteAddr()).thenReturn("198.51.100.25");
        when(untrustedReq.getHeader("X-Forwarded-For")).thenReturn("203.0.113.99");
        when(untrustedReq.getHeader("X-Real-IP")).thenReturn("203.0.113.99");
        assertThat(trustedLimiter.resolveClientIp(untrustedReq)).isEqualTo("198.51.100.25");

        // Docker subnet outside configured CIDR must also be treated as untrusted
        when(untrustedReq.getRemoteAddr()).thenReturn("172.19.0.5");
        assertThat(trustedLimiter.resolveClientIp(untrustedReq)).isEqualTo("172.19.0.5");

        // Peer inside configured trusted CIDR honors rightmost X-Forwarded-For
        HttpServletRequest trustedReq = mock(HttpServletRequest.class);
        when(trustedReq.getRemoteAddr()).thenReturn("172.18.0.10");
        when(trustedReq.getHeader("X-Forwarded-For")).thenReturn("198.51.100.55");
        assertThat(trustedLimiter.resolveClientIp(trustedReq)).isEqualTo("198.51.100.55");

        // IPv6 trusted proxy peer also honors forwarded client IP
        when(trustedReq.getRemoteAddr()).thenReturn("0:0:0:0:0:0:0:1");
        when(trustedReq.getHeader("X-Forwarded-For")).thenReturn("2001:db8::42");
        assertThat(trustedLimiter.resolveClientIp(trustedReq)).isEqualTo("2001:db8:0:0:0:0:0:42");
    }

    @Test
    void rejectsInvalidTrustedProxyCidrConfiguration() {
        RunWeaveProperties invalidProps = new RunWeaveProperties(
                properties.jwt(),
                properties.worker(),
                properties.scheduler(),
                properties.retry(),
                new RunWeaveProperties.RateLimitProperties(
                        true,
                        properties.rateLimit().register(),
                        properties.rateLimit().login(),
                        properties.rateLimit().refresh(),
                        properties.rateLimit().jobCreate(),
                        properties.rateLimit().effectiveScheduleCreate(),
                        List.of("172.18.0.0/99")
                )
        );
        assertThatThrownBy(() -> new RateLimiterService(redisTemplate, invalidProps))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
