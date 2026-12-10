package com.runweave.dashboard;

import com.runweave.auth.AuthenticatedUser;
import org.springframework.context.annotation.Profile;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1")
public class DashboardController {

    private final DashboardService dashboardService;

    public DashboardController(DashboardService dashboardService) {
        this.dashboardService = dashboardService;
    }

    @GetMapping("/dashboard/summary")
    public DashboardDtos.UserDashboardSummary getUserSummary(@AuthenticationPrincipal AuthenticatedUser user) {
        return dashboardService.getUserSummary(user);
    }

    @GetMapping("/admin/dashboard/summary")
    @PreAuthorize("hasRole('ADMIN')")
    public DashboardDtos.AdminDashboardSummary getAdminSummary() {
        return dashboardService.getAdminSummary();
    }
}
