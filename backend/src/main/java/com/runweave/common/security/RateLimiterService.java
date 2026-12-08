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

import java.util.List;

@Service
@Profile({"api", "all"})
public class RateLimiterService {

    private static final Logger log = LoggerFactory.getLogger(RateLimiterService.class);

    private static final DefaultRedisScript<Long> INCREMENT_WITH_EXPIRY_SCRIPT = new DefaultRedisScript<>("""
            local current = redis.call('INCR', KEYS[1])
            if current == 1 then
                redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
            end
            return current
            """, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final RunWeaveProperties properties;

    public RateLimiterService(StringRedisTemplate redisTemplate, RunWeaveProperties properties) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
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
        if (properties.rateLimit().trustForwardedHeaders()) {
            String forwarded = request.getHeader("X-Forwarded-For");
            if (forwarded != null && !forwarded.isBlank()) {
                return forwarded.split(",")[0].trim();
            }
        }
        return request.getRemoteAddr() != null ? request.getRemoteAddr() : "unknown";
    }
}
