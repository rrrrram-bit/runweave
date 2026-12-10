package com.runweave.outbox;

import com.runweave.common.domain.OutboxStatus;
import org.springframework.context.annotation.Profile;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1/admin/outbox")
@PreAuthorize("hasRole('ADMIN')")
public class OutboxAdminController {

    private final OutboxAdminService outboxAdminService;

    public OutboxAdminController(OutboxAdminService outboxAdminService) {
        this.outboxAdminService = outboxAdminService;
    }

    @GetMapping
    public OutboxAdminDtos.OutboxPage listEvents(
            @RequestParam(required = false) OutboxStatus status,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return outboxAdminService.listEvents(status, page, size);
    }

    @GetMapping("/{eventId}")
    public OutboxAdminDtos.OutboxEventResponse getEvent(@PathVariable UUID eventId) {
        return outboxAdminService.getEvent(eventId);
    }

    @PostMapping("/{eventId}/retry")
    public OutboxAdminDtos.OutboxRetryResponse retryEvent(@PathVariable UUID eventId) {
        return outboxAdminService.retryEvent(eventId);
    }
}
