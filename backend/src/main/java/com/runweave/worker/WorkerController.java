package com.runweave.worker;

import org.springframework.context.annotation.Profile;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1/workers")
@PreAuthorize("hasRole('ADMIN')")
public class WorkerController {

    private final WorkerMonitoringService workerMonitoringService;

    public WorkerController(WorkerMonitoringService workerMonitoringService) {
        this.workerMonitoringService = workerMonitoringService;
    }

    @GetMapping
    public WorkerDtos.WorkersPage listWorkers(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return workerMonitoringService.listWorkers(page, size);
    }

    @GetMapping("/{workerId}")
    public WorkerDtos.WorkerResponse getWorker(@PathVariable String workerId) {
        return workerMonitoringService.getWorker(workerId);
    }
}
