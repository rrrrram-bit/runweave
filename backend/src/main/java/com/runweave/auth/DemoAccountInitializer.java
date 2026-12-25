package com.runweave.auth;

import com.runweave.common.config.DemoProperties;
import com.runweave.common.domain.Role;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;

/**
 * Idempotently provisions the configured restricted {@link Role#DEMO} account when
 * {@code runweave.demo.enabled=true}. Never downgrades or overwrites an existing {@link Role#ADMIN}.
 */
@Component
@Profile({"api", "all"})
public class DemoAccountInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(DemoAccountInitializer.class);

    private final DemoProperties demoProperties;
    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;

    public DemoAccountInitializer(DemoProperties demoProperties,
                                  UserRepository userRepository,
                                  PasswordEncoder passwordEncoder) {
        this.demoProperties = Objects.requireNonNull(demoProperties, "demoProperties must not be null");
        this.userRepository = Objects.requireNonNull(userRepository, "userRepository must not be null");
        this.passwordEncoder = Objects.requireNonNull(passwordEncoder, "passwordEncoder must not be null");
    }

    @Override
    @Transactional
    public void run(ApplicationArguments args) {
        ensureDemoAccountIfEnabled();
    }

    public void ensureDemoAccountIfEnabled() {
        if (!demoProperties.enabled()) {
            return;
        }
        String email = demoProperties.accountEmail().trim().toLowerCase();
        String rawPassword = demoProperties.accountPassword();
        if (rawPassword == null || rawPassword.length() < 12) {
            throw new IllegalStateException(
                    "runweave.demo.account-password must be at least 12 characters when demo mode is enabled");
        }

        User user = userRepository.findByEmailIgnoreCase(email).orElse(null);
        if (user == null) {
            user = new User();
            user.setEmail(email);
            user.setPasswordHash(passwordEncoder.encode(rawPassword));
            user.setFullName(demoProperties.accountFullName().trim());
            user.setRole(Role.DEMO);
            user.setActive(true);
            userRepository.saveAndFlush(user);
            log.info("Provisioned restricted DEMO account {}", email);
            return;
        }

        if (user.getRole() == Role.ADMIN) {
            throw new IllegalStateException(
                    "Refusing to repurpose existing ADMIN account '" + email + "' as DEMO account");
        }

        boolean changed = false;
        if (user.getRole() != Role.DEMO) {
            user.setRole(Role.DEMO);
            changed = true;
        }
        if (!user.isActive()) {
            user.setActive(true);
            changed = true;
        }
        String expectedName = demoProperties.accountFullName().trim();
        if (!expectedName.equals(user.getFullName())) {
            user.setFullName(expectedName);
            changed = true;
        }
        if (!passwordEncoder.matches(rawPassword, user.getPasswordHash())) {
            user.setPasswordHash(passwordEncoder.encode(rawPassword));
            changed = true;
        }
        if (changed) {
            user.setUpdatedAt(Instant.now());
            userRepository.saveAndFlush(user);
            log.info("Synchronized restricted DEMO account {}", email);
        }
    }
}
