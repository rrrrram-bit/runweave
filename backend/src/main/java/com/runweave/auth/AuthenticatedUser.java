package com.runweave.auth;

import com.runweave.common.domain.Role;
import java.util.UUID;

public record AuthenticatedUser(
        UUID id,
        String email,
        Role role
) {
    public boolean isAdmin() {
        return role == Role.ADMIN;
    }

    public boolean isDemo() {
        return role == Role.DEMO;
    }
}
