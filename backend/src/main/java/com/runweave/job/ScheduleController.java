package com.runweave.job;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.config.DemoProperties;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.security.RateLimiterService;
import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1/schedules")
public class ScheduleController {

    private final ScheduleService scheduleService;
    private final RateLimiterService rateLimiterService;
    private final RunWeaveProperties properties;
    private final DemoProperties demoProperties;

    public ScheduleController(ScheduleService scheduleService,
                              RateLimiterService rateLimiterService,
                              RunWeaveProperties properties,
                              DemoProperties demoProperties) {
        this.scheduleService = scheduleService;
        this.rateLimiterService = rateLimiterService;
        this.properties = properties;
        this.demoProperties = demoProperties;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ScheduleDtos.ScheduleResponse createSchedule(
            @AuthenticationPrincipal AuthenticatedUser user,
            @Valid @RequestBody ScheduleDtos.CreateScheduleRequest request) {
        if (user.isDemo()) {
            rateLimiterService.checkUserLimit(
                    "demo_schedule_create",
                    demoProperties.effectiveScheduleCreateLimit(),
                    user.id().toString()
            );
        } else {
            rateLimiterService.checkUserLimit(
                    "schedule_create",
                    properties.rateLimit().effectiveScheduleCreate(),
                    user.id().toString()
            );
        }
        return scheduleService.createSchedule(user, request);
    }

    @GetMapping
    public Page<ScheduleDtos.ScheduleResponse> listSchedules(
            @AuthenticationPrincipal AuthenticatedUser user,
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer size,
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        if (page != null && page < 0) {
            throw new BadRequestException("invalid-pagination", "page must be greater than or equal to 0");
        }
        if (size != null && (size < 1 || size > 100)) {
            throw new BadRequestException("invalid-pagination", "size must be between 1 and 100");
        }
        return scheduleService.listSchedules(user, pageable);
    }

    @GetMapping("/{scheduleId}")
    public ScheduleDtos.ScheduleResponse getSchedule(@AuthenticationPrincipal AuthenticatedUser user,
                                                     @PathVariable UUID scheduleId) {
        return scheduleService.getSchedule(user, scheduleId);
    }

    @PostMapping("/{scheduleId}/pause")
    public ScheduleDtos.ScheduleResponse pauseSchedule(@AuthenticationPrincipal AuthenticatedUser user,
                                                       @PathVariable UUID scheduleId) {
        return scheduleService.pauseSchedule(user, scheduleId);
    }

    @PostMapping("/{scheduleId}/resume")
    public ScheduleDtos.ScheduleResponse resumeSchedule(@AuthenticationPrincipal AuthenticatedUser user,
                                                        @PathVariable UUID scheduleId) {
        return scheduleService.resumeSchedule(user, scheduleId);
    }

    @DeleteMapping("/{scheduleId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteSchedule(@AuthenticationPrincipal AuthenticatedUser user,
                               @PathVariable UUID scheduleId) {
        scheduleService.deleteSchedule(user, scheduleId);
    }
}
