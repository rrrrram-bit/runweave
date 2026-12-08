package com.runweave.job;

import com.runweave.auth.AuthenticatedUser;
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

    public ScheduleController(ScheduleService scheduleService) {
        this.scheduleService = scheduleService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ScheduleDtos.ScheduleResponse createSchedule(
            @AuthenticationPrincipal AuthenticatedUser user,
            @Valid @RequestBody ScheduleDtos.CreateScheduleRequest request) {
        return scheduleService.createSchedule(user, request);
    }

    @GetMapping
    public Page<ScheduleDtos.ScheduleResponse> listSchedules(
            @AuthenticationPrincipal AuthenticatedUser user,
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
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
