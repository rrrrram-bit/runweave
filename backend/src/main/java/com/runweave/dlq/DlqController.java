package com.runweave.dlq;

import com.runweave.auth.AuthenticatedUser;
import org.springframework.context.annotation.Profile;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1/dlq")
@PreAuthorize("hasRole('ADMIN')")
public class DlqController {

    private final DlqService dlqService;

    public DlqController(DlqService dlqService) {
        this.dlqService = dlqService;
    }

    @GetMapping
    public DlqDtos.DlqPage listEntries(
            @RequestParam(defaultValue = "true") boolean unresolvedOnly,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return dlqService.listEntries(unresolvedOnly, page, size);
    }

    @GetMapping("/{dlqId}")
    public DlqDtos.DlqEntryResponse getEntry(@PathVariable UUID dlqId) {
        return dlqService.getEntry(dlqId);
    }

    @PostMapping("/{dlqId}/replay")
    public DlqDtos.DlqReplayResponse replay(
            @PathVariable UUID dlqId,
            @AuthenticationPrincipal AuthenticatedUser admin) {
        return dlqService.replay(dlqId, admin);
    }
}
