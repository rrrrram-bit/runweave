package com.runweave.monitoring;

import com.runweave.auth.JwtService;
import com.runweave.auth.User;
import com.runweave.auth.UserRepository;
import com.runweave.common.domain.Role;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

final class ObservabilitySecurityAssertions {

    private ObservabilitySecurityAssertions() {
    }

    record Tokens(String userToken, String adminToken) {
    }

    static Tokens seedUsersAndTokens(UserRepository userRepository, JwtService jwtService, String prefix) {
        User admin = new User();
        admin.setEmail(prefix + "-admin-" + UUID.randomUUID() + "@runweave.io");
        admin.setFullName("Admin User");
        admin.setPasswordHash("hashed-password");
        admin.setRole(Role.ADMIN);
        admin = userRepository.save(admin);

        User regular = new User();
        regular.setEmail(prefix + "-user-" + UUID.randomUUID() + "@runweave.io");
        regular.setFullName("Regular User");
        regular.setPasswordHash("hashed-password");
        regular.setRole(Role.USER);
        regular = userRepository.save(regular);

        return new Tokens(
                "Bearer " + jwtService.generateAccessToken(regular),
                "Bearer " + jwtService.generateAccessToken(admin)
        );
    }

    static void assertActuatorSecurity(MockMvc mockMvc, Tokens tokens) throws Exception {
        // Health summary is public; details hidden from anonymous and USER
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        mockMvc.perform(get("/actuator/health")
                        .header(HttpHeaders.AUTHORIZATION, tokens.userToken()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        mockMvc.perform(get("/actuator/health")
                        .header(HttpHeaders.AUTHORIZATION, tokens.adminToken()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components.db.status").value("UP"))
                .andExpect(jsonPath("$.components.redis.status").value("UP"));

        // Liveness and readiness probes are public without component details
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        mockMvc.perform(get("/actuator/health/readiness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components").doesNotExist());

        // Info is public with safe build metadata
        mockMvc.perform(get("/actuator/info"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.build.artifact").value("runweave-backend"));

        // Metrics & Prometheus: 401 anonymous, 403 USER, 200 ADMIN
        mockMvc.perform(get("/actuator/metrics"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/metrics")
                        .header(HttpHeaders.AUTHORIZATION, tokens.userToken()))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/actuator/metrics")
                        .header(HttpHeaders.AUTHORIZATION, tokens.adminToken()))
                .andExpect(status().isOk());

        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/prometheus")
                        .header(HttpHeaders.AUTHORIZATION, tokens.userToken()))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/actuator/prometheus")
                        .header(HttpHeaders.AUTHORIZATION, tokens.adminToken()))
                .andExpect(status().isOk());
    }
}
