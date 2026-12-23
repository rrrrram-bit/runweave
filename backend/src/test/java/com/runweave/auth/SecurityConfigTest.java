package com.runweave.auth;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.CorsConfigurationSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SecurityConfigTest {

    private final SecurityConfig securityConfig = new SecurityConfig();

    @Test
    void defaultsToLoopbackOriginPatternsWhenBlank() {
        CorsConfigurationSource source = securityConfig.corsConfigurationSource("   ");
        CorsConfiguration config = source.getCorsConfiguration(new MockHttpServletRequest());

        assertThat(config).isNotNull();
        assertThat(config.getAllowedOriginPatterns())
                .containsExactly("http://localhost:*", "http://127.0.0.1:*");
    }

    @Test
    void parsesCommaSeparatedConfiguredOriginPatterns() {
        CorsConfigurationSource source = securityConfig.corsConfigurationSource(
                " https://runweave.example.com , http://localhost:* , https://app.example.org "
        );
        CorsConfiguration config = source.getCorsConfiguration(new MockHttpServletRequest());

        assertThat(config).isNotNull();
        assertThat(config.getAllowedOriginPatterns())
                .isEqualTo(List.of("https://runweave.example.com", "http://localhost:*", "https://app.example.org"));
    }
}
