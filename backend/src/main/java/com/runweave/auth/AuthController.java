package com.runweave.auth;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.security.RateLimiterService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1/auth")
public class AuthController {

    private final AuthService authService;
    private final RateLimiterService rateLimiterService;
    private final RunWeaveProperties properties;

    public AuthController(AuthService authService,
                          RateLimiterService rateLimiterService,
                          RunWeaveProperties properties) {
        this.authService = authService;
        this.rateLimiterService = rateLimiterService;
        this.properties = properties;
    }

    @PostMapping("/register")
    @ResponseStatus(HttpStatus.CREATED)
    public AuthDtos.UserProfileResponse register(@Valid @RequestBody AuthDtos.RegisterRequest request,
                                                 HttpServletRequest httpRequest) {
        rateLimiterService.checkAuthLimit("auth_register", properties.rateLimit().register(), httpRequest);
        return authService.register(request);
    }

    @PostMapping("/login")
    public AuthDtos.AuthResponse login(@Valid @RequestBody AuthDtos.LoginRequest request,
                                       HttpServletRequest httpRequest) {
        rateLimiterService.checkAuthLimit("auth_login", properties.rateLimit().login(), httpRequest);
        return authService.login(request);
    }

    @PostMapping("/refresh")
    public AuthDtos.AuthResponse refresh(@Valid @RequestBody AuthDtos.RefreshRequest request,
                                         HttpServletRequest httpRequest) {
        rateLimiterService.checkAuthLimit("auth_refresh", properties.rateLimit().refresh(), httpRequest);
        return authService.refresh(request);
    }

    @PostMapping("/logout")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void logout(@Valid @RequestBody AuthDtos.RefreshRequest request) {
        authService.logout(request);
    }

    @GetMapping("/me")
    public AuthDtos.UserProfileResponse me(@AuthenticationPrincipal AuthenticatedUser user) {
        return authService.getProfile(user.id());
    }
}
