package com.runweave.auth;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.Role;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JwtServiceTest {

    private RunWeaveProperties propsWithSecret(String secret) {
        return new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties(secret, 900, 604800),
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
    }

    @Test
    void rejectsBlankSecret() {
        assertThatThrownBy(() -> new JwtService(propsWithSecret("   ")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("RUNWEAVE_JWT_SECRET");
    }

    @Test
    void rejectsWeakShortSecret() {
        assertThatThrownBy(() -> new JwtService(propsWithSecret("too-short-secret")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("32 bytes");
    }

    @Test
    void acceptsValid256BitSecretAndRoundTripsToken() throws Exception {
        String validSecret = "0123456789abcdef0123456789abcdef";
        JwtService jwtService = new JwtService(propsWithSecret(validSecret));

        User user = new User();
        Field idField = User.class.getDeclaredField("id");
        idField.setAccessible(true);
        UUID userId = UUID.randomUUID();
        idField.set(user, userId);
        user.setEmail("arch@runweave.io");
        user.setRole(Role.ADMIN);

        String token = jwtService.generateAccessToken(user);
        AuthenticatedUser parsed = jwtService.parseAccessToken(token);

        assertThat(parsed.id()).isEqualTo(userId);
        assertThat(parsed.email()).isEqualTo("arch@runweave.io");
        assertThat(parsed.role()).isEqualTo(Role.ADMIN);
    }
}
