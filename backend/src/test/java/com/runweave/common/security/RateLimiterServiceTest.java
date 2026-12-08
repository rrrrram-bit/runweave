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
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 100, 60, 50),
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
}
