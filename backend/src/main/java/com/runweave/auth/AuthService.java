package com.runweave.auth;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.Role;
import com.runweave.common.exception.ConflictException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.common.exception.UnauthorizedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@Profile({"api", "all"})
public class AuthService {

    private static final Logger log = LoggerFactory.getLogger(AuthService.class);

    private final UserRepository userRepository;
    private final RefreshTokenRepository refreshTokenRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtService jwtService;
    private final RunWeaveProperties properties;
    private final TransactionTemplate requiresNewTxTemplate;

    public AuthService(UserRepository userRepository,
                       RefreshTokenRepository refreshTokenRepository,
                       PasswordEncoder passwordEncoder,
                       JwtService jwtService,
                       RunWeaveProperties properties,
                       PlatformTransactionManager transactionManager) {
        this.userRepository = userRepository;
        this.refreshTokenRepository = refreshTokenRepository;
        this.passwordEncoder = passwordEncoder;
        this.jwtService = jwtService;
        this.properties = properties;
        TransactionTemplate template = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager must not be null"));
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTxTemplate = template;
    }

    @Transactional
    public AuthDtos.UserProfileResponse register(AuthDtos.RegisterRequest request) {
        String normalizedEmail = request.email().trim().toLowerCase();
        if (userRepository.existsByEmailIgnoreCase(normalizedEmail)) {
            throw new ConflictException("An account with this email already exists");
        }

        User user = new User();
        user.setEmail(normalizedEmail);
        user.setPasswordHash(passwordEncoder.encode(request.password()));
        user.setFullName(request.fullName().trim());
        user.setRole(Role.USER);
        user.setActive(true);
        try {
            user = userRepository.saveAndFlush(user);
        } catch (DataIntegrityViolationException ex) {
            throw new ConflictException("An account with this email already exists");
        }
        return AuthDtos.UserProfileResponse.from(user);
    }

    @Transactional
    public AuthDtos.AuthResponse login(AuthDtos.LoginRequest request) {
        User user = userRepository.findByEmailIgnoreCase(request.email().trim())
                .orElseThrow(() -> new UnauthorizedException("Invalid email or password"));

        if (!user.isActive() || !passwordEncoder.matches(request.password(), user.getPasswordHash())) {
            throw new UnauthorizedException("Invalid email or password");
        }

        return issueTokens(user, UUID.randomUUID());
    }

    @Transactional
    public AuthDtos.AuthResponse refresh(AuthDtos.RefreshRequest request) {
        String hash = jwtService.hashToken(request.refreshToken());
        Optional<RefreshToken> consumedOpt = refreshTokenRepository.consumeActiveToken(hash);
        if (consumedOpt.isEmpty()) {
            RefreshToken existing = refreshTokenRepository.findByTokenHash(hash)
                    .orElseThrow(() -> new UnauthorizedException("Invalid refresh token"));
            if (existing.getRevokedAt() != null) {
                Integer revokedCount = requiresNewTxTemplate.execute(status ->
                        refreshTokenRepository.revokeActiveFamily(existing.getFamilyId(), existing.getUserId()));
                log.warn("Rejected reuse of revoked refresh token for user {} family {}; revoked {} active session token(s)",
                        existing.getUserId(), existing.getFamilyId(), revokedCount != null ? revokedCount : 0);
            }
            throw new UnauthorizedException("Refresh token is expired or revoked");
        }

        RefreshToken consumed = consumedOpt.get();
        User user = userRepository.findById(consumed.getUserId())
                .orElseThrow(() -> new UnauthorizedException("User no longer exists"));
        if (!user.isActive()) {
            requiresNewTxTemplate.execute(status ->
                    refreshTokenRepository.revokeActiveFamily(consumed.getFamilyId(), consumed.getUserId()));
            throw new UnauthorizedException("User account is disabled");
        }

        return issueTokens(user, consumed.getFamilyId());
    }

    @Transactional
    public void logout(AuthDtos.RefreshRequest request) {
        String hash = jwtService.hashToken(request.refreshToken());
        refreshTokenRepository.revokeIfActive(hash);
    }

    @Transactional(readOnly = true)
    public AuthDtos.UserProfileResponse getProfile(UUID userId) {
        User user = userRepository.findById(userId)
                .orElseThrow(() -> new ResourceNotFoundException("User not found"));
        return AuthDtos.UserProfileResponse.from(user);
    }

    private AuthDtos.AuthResponse issueTokens(User user, UUID familyId) {
        String accessToken = jwtService.generateAccessToken(user);
        String rawRefreshToken = jwtService.generateOpaqueRefreshToken();

        RefreshToken rt = new RefreshToken();
        rt.setUserId(user.getId());
        rt.setFamilyId(familyId);
        rt.setTokenHash(jwtService.hashToken(rawRefreshToken));
        rt.setExpiresAt(Instant.now().plusSeconds(properties.jwt().refreshTokenExpirationSeconds()));
        refreshTokenRepository.save(rt);

        return new AuthDtos.AuthResponse(
                accessToken,
                rawRefreshToken,
                "Bearer",
                properties.jwt().accessTokenExpirationSeconds(),
                AuthDtos.UserProfileResponse.from(user)
        );
    }
}
