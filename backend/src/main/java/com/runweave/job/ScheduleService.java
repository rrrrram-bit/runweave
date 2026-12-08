package com.runweave.job;

import com.runweave.auth.AuthenticatedUser;
import com.runweave.common.domain.JobPriority;
import com.runweave.common.domain.JobType;
import com.runweave.common.domain.MisfirePolicy;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ForbiddenException;
import com.runweave.common.exception.ResourceNotFoundException;
import com.runweave.common.security.SsrfValidator;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.UUID;

@Service
public class ScheduleService {

    private final JobScheduleRepository scheduleRepository;
    private final SsrfValidator ssrfValidator;

    public ScheduleService(JobScheduleRepository scheduleRepository, SsrfValidator ssrfValidator) {
        this.scheduleRepository = scheduleRepository;
        this.ssrfValidator = ssrfValidator;
    }

    @Transactional
    public ScheduleDtos.ScheduleResponse createSchedule(AuthenticatedUser user,
                                                        ScheduleDtos.CreateScheduleRequest req) {
        CronExpression cron = parseCron(req.cronExpression());
        ZoneId zone = parseZone(req.timezone());

        if (req.jobType() == JobType.HTTP_WEBHOOK) {
            Object urlObj = req.payload() != null ? req.payload().get("url") : null;
            ssrfValidator.validateAndResolve(urlObj != null ? urlObj.toString() : null);
        }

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
        schedule.setMaxRetries(req.maxRetries() != null ? req.maxRetries() : 3);
        schedule.setInitialBackoffMs(req.initialBackoffMs() != null ? req.initialBackoffMs() : 5000L);
        schedule.setBackoffMultiplier(req.backoffMultiplier() != null ? req.backoffMultiplier() : 2.0);
        schedule.setTimeoutMs(req.timeoutMs() != null ? req.timeoutMs() : 300_000L);
        schedule.setPayload(req.payload() != null ? req.payload() : Map.of());
        schedule.setActive(true);
        schedule.setNextRunAt(next.toInstant());

        schedule = scheduleRepository.save(schedule);
        return ScheduleDtos.ScheduleResponse.from(schedule);
    }

    @Transactional(readOnly = true)
    public Page<ScheduleDtos.ScheduleResponse> listSchedules(AuthenticatedUser user, Pageable pageable) {
        if (user.isAdmin()) {
            return scheduleRepository.findAll(pageable).map(ScheduleDtos.ScheduleResponse::from);
        }
        return scheduleRepository.findByCreatedByOrderByCreatedAtDesc(user.id(), pageable)
                .map(ScheduleDtos.ScheduleResponse::from);
    }

    @Transactional(readOnly = true)
    public ScheduleDtos.ScheduleResponse getSchedule(AuthenticatedUser user, UUID scheduleId) {
        return ScheduleDtos.ScheduleResponse.from(getOwnedSchedule(user, scheduleId));
    }

    @Transactional
    public ScheduleDtos.ScheduleResponse pauseSchedule(AuthenticatedUser user, UUID scheduleId) {
        JobSchedule schedule = getOwnedSchedule(user, scheduleId);
        schedule.setActive(false);
        schedule.setUpdatedAt(Instant.now());
        return ScheduleDtos.ScheduleResponse.from(scheduleRepository.save(schedule));
    }

    @Transactional
    public ScheduleDtos.ScheduleResponse resumeSchedule(AuthenticatedUser user, UUID scheduleId) {
        JobSchedule schedule = getOwnedSchedule(user, scheduleId);
        CronExpression cron = parseCron(schedule.getCronExpression());
        ZoneId zone = parseZone(schedule.getTimezone());
        ZonedDateTime next = cron.next(ZonedDateTime.now(zone));
        if (next == null) {
            throw new BadRequestException("Cron expression has no future occurrences");
        }
        schedule.setActive(true);
        schedule.setNextRunAt(next.toInstant());
        schedule.setUpdatedAt(Instant.now());
        return ScheduleDtos.ScheduleResponse.from(scheduleRepository.save(schedule));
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
