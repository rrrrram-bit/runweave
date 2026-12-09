package com.runweave.common.security;

import com.runweave.common.exception.BadRequestException;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.URI;
import java.util.Objects;

/**
 * API-layer SSRF preflight validator delegating to {@link WebhookTargetValidator}
 * and {@link IanaSpecialPurposeRegistry}.
 */
@Component
public class SsrfValidator {

    private final WebhookTargetValidator targetValidator;
    private final IanaSpecialPurposeRegistry registry;

    public SsrfValidator(WebhookTargetValidator targetValidator, IanaSpecialPurposeRegistry registry) {
        this.targetValidator = Objects.requireNonNull(targetValidator, "targetValidator must not be null");
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
    }

    public ValidatedTarget validateAndResolve(String rawUrl) {
        try {
            ValidatedWebhookTarget target = targetValidator.validateAndResolve(rawUrl);
            return new ValidatedTarget(
                    target.canonicalUri(),
                    target.asciiHost(),
                    target.port(),
                    target.pinnedAddresses().getFirst()
            );
        } catch (SsrfBlockedException ex) {
            throw new BadRequestException("ssrf-blocked", ex.getMessage());
        }
    }

    public boolean isRestrictedAddress(InetAddress address) {
        return registry.isRestricted(address);
    }

    public record ValidatedTarget(URI uri, String host, int port, InetAddress pinnedAddress) {}
}
