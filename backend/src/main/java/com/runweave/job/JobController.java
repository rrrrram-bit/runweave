package com.runweave.job;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.JobType;
import com.runweave.common.security.RateLimiterService;
import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@Profile({"api", "all"})
@RequestMapping("/api/v1")
public class JobController {

    private final JobService jobService;
    private final RateLimiterService rateLimiterService;
    private final RunWeaveProperties properties;

    public JobController(JobService jobService,
                         RateLimiterService rateLimiterService,
                         RunWeaveProperties properties) {
        this.jobService = jobService;
        this.rateLimiterService = rateLimiterService;
        this.properties = properties;
    }

    @PostMapping("/jobs")
    public ResponseEntity<JobDtos.JobResponse> createJob(
            @AuthenticationPrincipal AuthenticatedUser user,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody JobDtos.CreateJobRequest request) {
        rateLimiterService.checkUserLimit("job_create", properties.rateLimit().jobCreate(), user.id().toString());
        JobService.CreateJobResult result = jobService.createJob(user, request, idempotencyKey);
        return ResponseEntity.status(result.created() ? HttpStatus.CREATED : HttpStatus.OK).body(result.job());
    }

    @GetMapping("/jobs")
    public Page<JobDtos.JobResponse> listJobs(
            @AuthenticationPrincipal AuthenticatedUser user,
            @RequestParam(required = false) UUID userId,
            @RequestParam(required = false) JobStatus status,
            @RequestParam(required = false) JobPriority priority,
            @RequestParam(required = false) JobType jobType,
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        return jobService.listJobs(user, userId, status, priority, jobType, pageable);
    }

    @GetMapping("/jobs/{jobId}")
    public JobDtos.JobResponse getJob(@AuthenticationPrincipal AuthenticatedUser user,
                                      @PathVariable UUID jobId) {
        return jobService.getJob(user, jobId);
    }

    @GetMapping("/admin/jobs/{jobId}")
    @PreAuthorize("hasRole('ADMIN')")
    public JobDtos.AdminJobResponse getAdminJob(@PathVariable UUID jobId) {
        return jobService.getAdminJob(jobId);
    }

    @PostMapping("/jobs/{jobId}/cancel")
    public JobDtos.JobResponse cancelJob(@AuthenticationPrincipal AuthenticatedUser user,
                                         @PathVariable UUID jobId) {
        return jobService.cancelJob(user, jobId);
    }

    @GetMapping("/jobs/{jobId}/executions")
    public JobDtos.JobExecutionsPage getExecutions(@AuthenticationPrincipal AuthenticatedUser user,
                                                   @PathVariable UUID jobId,
                                                   @RequestParam(defaultValue = "0") int page,
                                                   @RequestParam(defaultValue = "20") int size) {
        return jobService.getExecutions(user, jobId, page, size);
    }

    @GetMapping("/executions/{executionId}/logs")
    public JobDtos.JobLogsPage getLogs(@AuthenticationPrincipal AuthenticatedUser user,
                                       @PathVariable UUID executionId,
                                       @RequestParam(defaultValue = "0") long afterId,
                                       @RequestParam(defaultValue = "100") int limit) {
        return jobService.getLogs(user, executionId, afterId, limit);
    }
}
