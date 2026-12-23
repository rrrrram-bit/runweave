package com.runweave.scheduler;

import com.runweave.RunWeaveApplication;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class SchedulerProfileTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Test
    void schedulerComponentsPresentInSchedulerAndAllAndAbsentInApiAndWorker() {
        for (String profile : new String[]{"scheduler", "all"}) {
            try (ConfigurableApplicationContext ctx = startContext(profile)) {
                assertThat(ctx.getBeansOfType(DelayedJobPromoter.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(RecurringScheduleGenerator.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(RedisReconciliationService.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(LeaseReaperService.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(WorkerHealthReconciliationService.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(RetentionCleanupService.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(RetentionCleanupScheduler.class)).hasSize(1);

                TaskScheduler scheduler = ctx.getBean(TaskScheduler.class);
                assertThat(scheduler).isInstanceOf(ThreadPoolTaskScheduler.class);
                assertThat(((ThreadPoolTaskScheduler) scheduler)
                        .getScheduledThreadPoolExecutor()
                        .getCorePoolSize()).isEqualTo(10);
            }
        }

        for (String profile : new String[]{"api", "worker"}) {
            try (ConfigurableApplicationContext ctx = startContext(profile)) {
                assertThat(ctx.getBeansOfType(DelayedJobPromoter.class)).isEmpty();
                assertThat(ctx.getBeansOfType(RecurringScheduleGenerator.class)).isEmpty();
                assertThat(ctx.getBeansOfType(RedisReconciliationService.class)).isEmpty();
                assertThat(ctx.getBeansOfType(LeaseReaperService.class)).isEmpty();
                assertThat(ctx.getBeansOfType(WorkerHealthReconciliationService.class)).isEmpty();
                assertThat(ctx.getBeansOfType(RetentionCleanupService.class)).isEmpty();
                assertThat(ctx.getBeansOfType(RetentionCleanupScheduler.class)).isEmpty();

                TaskScheduler scheduler = ctx.getBean(TaskScheduler.class);
                assertThat(scheduler).isInstanceOf(ThreadPoolTaskScheduler.class);
                assertThat(((ThreadPoolTaskScheduler) scheduler)
                        .getScheduledThreadPoolExecutor()
                        .getCorePoolSize()).isEqualTo(10);
            }
        }
    }

    private ConfigurableApplicationContext startContext(String profile) {
        return new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles(profile)
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef"
                );
    }
}
