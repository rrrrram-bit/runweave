package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile({"scheduler", "all"})
public class RecurringScheduleGenerator {

    private final RecurringScheduleService recurringScheduleService;
    private final RunWeaveProperties properties;

    public RecurringScheduleGenerator(RecurringScheduleService recurringScheduleService,
                                      RunWeaveProperties properties) {
        this.recurringScheduleService = recurringScheduleService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${runweave.scheduler.promote-interval-ms:1000}",
               initialDelayString = "${runweave.scheduler.initial-delay-ms:0}")
    public void generateDueJobs() {
        recurringScheduleService.processDueSchedules(properties.scheduler().effectiveScheduleBatchSize());
    }
}
