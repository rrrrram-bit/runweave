package com.runweave.scheduler;

import com.runweave.common.domain.JobStatus;
import com.runweave.common.domain.MisfirePolicy;
import com.runweave.common.domain.ScheduleType;
import com.runweave.job.Job;
import com.runweave.job.JobRepository;
import com.runweave.job.JobSchedule;
import com.runweave.job.JobScheduleRepository;
import com.runweave.outbox.OutboxPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
@Profile({"scheduler", "all"})
public class RecurringScheduleService {

    private static final Logger log = LoggerFactory.getLogger(RecurringScheduleService.class);
    static final int CATCH_UP_MAX_OCCURRENCES = 10;

    private final JobScheduleRepository scheduleRepository;
    private final JobRepository jobRepository;
    private final OutboxPublisher outboxPublisher;

    public RecurringScheduleService(JobScheduleRepository scheduleRepository,
                                    JobRepository jobRepository,
                                    OutboxPublisher outboxPublisher) {
        this.scheduleRepository = scheduleRepository;
        this.jobRepository = jobRepository;
        this.outboxPublisher = outboxPublisher;
    }

    @Transactional
    public int processDueSchedules(int batchSize) {
        return processDueSchedules(batchSize, Instant.now());
    }

    @Transactional
    public int processDueSchedules(int batchSize, Instant now) {
        List<JobSchedule> dueSchedules = scheduleRepository.findDueSchedulesForUpdate(now, batchSize);
        if (dueSchedules.isEmpty()) {
            return 0;
        }

        int totalSpawned = 0;
        for (JobSchedule schedule : dueSchedules) {
            totalSpawned += processSingleSchedule(schedule, now);
        }
        return totalSpawned;
    }

    private int processSingleSchedule(JobSchedule schedule, Instant now) {
        CronExpression cron = CronExpression.parse(schedule.getCronExpression());
        ZoneId zone = ZoneId.of(schedule.getTimezone());
        ZonedDateTime tick = schedule.getNextRunAt().atZone(zone);

        if (tick.toInstant().isAfter(now)) {
            return 0;
        }

        int spawned = 0;
        MisfirePolicy policy = schedule.getMisfirePolicy() != null ? schedule.getMisfirePolicy() : MisfirePolicy.FIRE_ONCE;

        switch (policy) {
            case SKIP -> tick = cron.next(now.atZone(zone));
            case FIRE_ONCE -> {
                ZonedDateTime latestDue = findLatestOccurrenceAtOrBefore(cron, zone, tick, now);
                spawnJobForOccurrence(schedule, latestDue.toInstant());
                schedule.setLastRunAt(latestDue.toInstant());
                spawned = 1;
                tick = cron.next(now.atZone(zone));
            }
            case CATCH_UP -> {
                while (tick != null && !tick.toInstant().isAfter(now) && spawned < CATCH_UP_MAX_OCCURRENCES) {
                    Instant occurrence = tick.toInstant();
                    spawnJobForOccurrence(schedule, occurrence);
                    schedule.setLastRunAt(occurrence);
                    spawned++;
                    tick = cron.next(tick);
                }
            }
        }

        if (tick == null) {
            schedule.setActive(false);
        } else {
            schedule.setNextRunAt(tick.toInstant());
        }
        schedule.setUpdatedAt(now);
        scheduleRepository.save(schedule);

        if (spawned > 0) {
            log.debug("Schedule {} spawned {} job(s), nextRunAt={}", schedule.getId(), spawned, schedule.getNextRunAt());
        }
        return spawned;
    }

    /**
     * Binary-searches UTC epoch seconds in [firstDue, now] to locate the most recent
     * cron occurrence <= now in O(log(outageSeconds)), avoiding linear iteration over
     * millions of missed ticks during prolonged outages.
     */
    private ZonedDateTime findLatestOccurrenceAtOrBefore(CronExpression cron,
                                                           ZoneId zone,
                                                           ZonedDateTime firstDue,
                                                           Instant now) {
        ZonedDateTime latestDue = firstDue;
        long lo = firstDue.toInstant().getEpochSecond();
        long hi = now.getEpochSecond();

        while (lo < hi) {
            long mid = lo + (hi - lo) / 2;
            ZonedDateTime nextAfterMid = cron.next(Instant.ofEpochSecond(mid).atZone(zone));
            if (nextAfterMid == null || nextAfterMid.toInstant().isAfter(now)) {
                hi = mid;
            } else {
                latestDue = nextAfterMid;
                lo = nextAfterMid.toInstant().getEpochSecond();
            }
        }
        return latestDue;
    }

    private void spawnJobForOccurrence(JobSchedule schedule, Instant occurrence) {
        Job job = new Job();
        job.setScheduleId(schedule.getId());
        job.setScheduledFor(occurrence);
        job.setCreatedBy(schedule.getCreatedBy());
        job.setName(schedule.getName());
        job.setJobType(schedule.getJobType());
        job.setPayload(schedule.getPayload() != null ? new LinkedHashMap<>(schedule.getPayload()) : Map.of());
        job.setPriority(schedule.getPriority());
        job.setStatus(JobStatus.QUEUED);
        job.setScheduleType(ScheduleType.RECURRING);
        job.setMaxRetries(schedule.getMaxRetries());
        job.setInitialBackoffMs(schedule.getInitialBackoffMs());
        job.setBackoffMultiplier(schedule.getBackoffMultiplier());
        job.setTimeoutMs(schedule.getTimeoutMs());

        job = jobRepository.save(job);
        outboxPublisher.enqueueReady(job.getId(), job.getPriority(), "JOB_ENQUEUE_READY");
    }
}
