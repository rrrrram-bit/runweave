package com.runweave.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.MisfirePolicy;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ForbiddenException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.common.security.SsrfValidator;
import com.runweave.worker.handler.JobPayloadSupport;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Service
public class ScheduleService {

    private static final Set<String> ALLOWED_SCHEDULE_SORT_FIELDS = Set.of(
            "createdAt", "updatedAt", "name", "priority", "jobType", "nextRunAt", "active"
    );

    private final JobScheduleRepository scheduleRepository;
    private final SsrfValidator ssrfValidator;
    private final ObjectMapper objectMapper;
    private final DemoPolicyEnforcer demoPolicyEnforcer;

    public ScheduleService(JobScheduleRepository scheduleRepository, SsrfValidator ssrfValidator) {
        this(scheduleRepository, ssrfValidator, new ObjectMapper(), DemoPolicyEnforcer.defaults());
    }

    public ScheduleService(
            JobScheduleRepository scheduleRepository,
            SsrfValidator ssrfValidator,
            ObjectMapper objectMapper
    ) {
        this(scheduleRepository, ssrfValidator, objectMapper, DemoPolicyEnforcer.defaults());
    }

    @Autowired
    public ScheduleService(
            JobScheduleRepository scheduleRepository,
            SsrfValidator ssrfValidator,
            ObjectMapper objectMapper,
            DemoPolicyEnforcer demoPolicyEnforcer
    ) {
        this.scheduleRepository = scheduleRepository;
        this.ssrfValidator = ssrfValidator;
        this.objectMapper = objectMapper;
        this.demoPolicyEnforcer = java.util.Objects.requireNonNull(
                demoPolicyEnforcer, "demoPolicyEnforcer must not be null");
    }

    @Transactional
    public ScheduleDtos.ScheduleResponse createSchedule(AuthenticatedUser user,
                                                        ScheduleDtos.CreateScheduleRequest req) {
        if (req.name().indexOf('\0') >= 0) {
            throw new BadRequestException("Schedule name must not contain null bytes");
        }
        CronExpression cron = parseCron(req.cronExpression());
        ZoneId zone = parseZone(req.timezone());

        Map<String, Object> validatedPayload = JobPayloadSupport.validateSubmissionPayload(req.payload(), objectMapper);
        JobPayloadSupport.validateJobTypePayload(req.jobType(), validatedPayload, ssrfValidator);
        long activeCount = user.isDemo() ? scheduleRepository.countByCreatedByAndActiveTrue(user.id()) : 0L;
        DemoPolicyEnforcer.EffectiveExecutionCaps executionCaps = demoPolicyEnforcer.enforceScheduleCreatePolicy(
                user,
                req.jobType(),
                cron,
                zone,
                req.timeoutMs(),
                req.maxRetries(),
                validatedPayload,
                objectMapper,
                activeCount
        );

        ZonedDateTime next = cron.next(ZonedDateTime.now(zone));
        if (next == null) {
            throw new BadRequestException("Cron expression has no future occurrences");
        }

        JobSchedule schedule = new JobSchedule();
        schedule.setCreatedBy(user.id());
        schedule.setName(req.name().trim());
        schedule.setJobType(req.jobType());
        schedule.setPriority(req.priority() != null ? req.priority() : JobPriority.NORMAL);
        schedule.setCronExpression(req.cronExpression().trim());
        schedule.setTimezone(zone.getId());
        schedule.setMisfirePolicy(req.misfirePolicy() != null ? req.misfirePolicy() : MisfirePolicy.FIRE_ONCE);
        schedule.setMaxRetries(executionCaps.maxRetries());
        schedule.setInitialBackoffMs(req.initialBackoffMs() != null ? req.initialBackoffMs() : 5000L);
        schedule.setBackoffMultiplier(req.backoffMultiplier() != null ? req.backoffMultiplier() : 2.0);
        schedule.setTimeoutMs(executionCaps.timeoutMs());
        schedule.setPayload(new LinkedHashMap<>(validatedPayload));
        schedule.setActive(true);
        schedule.setNextRunAt(next.toInstant());

        schedule = scheduleRepository.save(schedule);
        return ScheduleDtos.ScheduleResponse.from(schedule, user);
    }

    @Transactional(readOnly = true)
    public Page<ScheduleDtos.ScheduleResponse> listSchedules(AuthenticatedUser user, Pageable pageable) {
        validateSort(pageable);
        if (user.isAdmin()) {
            return scheduleRepository.findAll(pageable).map(s -> ScheduleDtos.ScheduleResponse.from(s, user));
        }
        return scheduleRepository.findByCreatedBy(user.id(), pageable)
                .map(s -> ScheduleDtos.ScheduleResponse.from(s, user));
    }

    private static void validateSort(Pageable pageable) {
        if (pageable == null || pageable.getSort().isUnsorted()) {
            return;
        }
        pageable.getSort().forEach(order -> {
            if (!ALLOWED_SCHEDULE_SORT_FIELDS.contains(order.getProperty())) {
                throw new BadRequestException("invalid-sort", "Invalid sort property: " + order.getProperty());
            }
            if (order.isIgnoreCase() || order.getNullHandling() != Sort.NullHandling.NATIVE) {
                throw new BadRequestException("invalid-sort", "Unsupported sort modifier for property: " + order.getProperty());
            }
        });
    }

    @Transactional(readOnly = true)
    public ScheduleDtos.ScheduleResponse getSchedule(AuthenticatedUser user, UUID scheduleId) {
        return ScheduleDtos.ScheduleResponse.from(getOwnedSchedule(user, scheduleId), user);
    }

    @Transactional
    public ScheduleDtos.ScheduleResponse pauseSchedule(AuthenticatedUser user, UUID scheduleId) {
        JobSchedule schedule = getOwnedSchedule(user, scheduleId);
        schedule.setActive(false);
        schedule.setUpdatedAt(Instant.now());
        return ScheduleDtos.ScheduleResponse.from(scheduleRepository.save(schedule), user);
    }

    @Transactional
    public ScheduleDtos.ScheduleResponse resumeSchedule(AuthenticatedUser user, UUID scheduleId) {
        JobSchedule schedule = getOwnedSchedule(user, scheduleId);
        CronExpression cron = parseCron(schedule.getCronExpression());
        ZoneId zone = parseZone(schedule.getTimezone());
        if (user.isDemo() && !schedule.isActive()) {
            long activeCount = scheduleRepository.countByCreatedByAndActiveTrue(user.id());
            demoPolicyEnforcer.enforceScheduleResumePolicy(user, cron, zone, activeCount);
        }
        ZonedDateTime next = cron.next(ZonedDateTime.now(zone));
        if (next == null) {
            throw new BadRequestException("Cron expression has no future occurrences");
        }
        schedule.setActive(true);
        schedule.setNextRunAt(next.toInstant());
        schedule.setUpdatedAt(Instant.now());
        return ScheduleDtos.ScheduleResponse.from(scheduleRepository.save(schedule), user);
    }

    @Transactional
    public void deleteSchedule(AuthenticatedUser user, UUID scheduleId) {
        JobSchedule schedule = getOwnedSchedule(user, scheduleId);
        scheduleRepository.delete(schedule);
    }

    private JobSchedule getOwnedSchedule(AuthenticatedUser user, UUID scheduleId) {
        JobSchedule schedule = scheduleRepository.findById(scheduleId)
                .orElseThrow(() -> new ResourceNotFoundException("Schedule not found"));
        if (!user.isAdmin() && !schedule.getCreatedBy().equals(user.id())) {
            throw new ForbiddenException("You do not have permission to access this schedule");
        }
        return schedule;
    }

    private CronExpression parseCron(String expr) {
        try {
            return CronExpression.parse(expr.trim());
        } catch (IllegalArgumentException e) {
            throw new BadRequestException("Invalid 6-field Spring cron expression: " + e.getMessage());
        }
    }

    private ZoneId parseZone(String tz) {
        if (tz == null || tz.isBlank()) {
            return ZoneId.of("UTC");
        }
        try {
            return ZoneId.of(tz.trim());
        } catch (Exception e) {
            throw new BadRequestException("Invalid IANA timezone: " + tz);
        }
    }
}
