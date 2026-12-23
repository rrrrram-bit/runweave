package com.runweave.common.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Configures a bounded {@link ThreadPoolTaskScheduler} for {@code @Scheduled} tasks.
 *
 * <p>When {@code spring.threads.virtual.enabled=true}, Spring Boot's default
 * {@code SimpleAsyncTaskScheduler} still executes {@code @Scheduled(fixedDelay...)} methods on a
 * single-threaded {@code ScheduledThreadPoolExecutor(1)} and ignores
 * {@code spring.task.scheduling.pool.size}. Defining an explicit {@link ThreadPoolTaskScheduler}
 * ensures distinct scheduled tasks run concurrently across the configured pool while preserving
 * {@code ScheduledExecutorService} non-overlap guarantees per fixed-delay task.</p>
 */
@Configuration
public class SchedulingConfig {

    @Bean(name = "taskScheduler")
    @ConditionalOnMissingBean({TaskScheduler.class, ScheduledExecutorService.class})
    public ThreadPoolTaskScheduler taskScheduler(
            @Value("${spring.task.scheduling.pool.size:10}") int poolSize,
            @Value("${spring.task.scheduling.thread-name-prefix:runweave-sched-}") String threadNamePrefix,
            @Value("${spring.task.scheduling.shutdown.await-termination:true}") boolean awaitTermination,
            @Value("${spring.task.scheduling.shutdown.await-termination-period:10s}") Duration awaitTerminationPeriod
    ) {
        if (poolSize < 1) {
            throw new IllegalArgumentException("spring.task.scheduling.pool.size must be at least 1");
        }
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(poolSize);
        scheduler.setThreadNamePrefix(threadNamePrefix);
        scheduler.setWaitForTasksToCompleteOnShutdown(awaitTermination);
        if (awaitTermination && awaitTerminationPeriod != null && !awaitTerminationPeriod.isNegative()) {
            scheduler.setAwaitTerminationSeconds((int) Math.min(Integer.MAX_VALUE, awaitTerminationPeriod.toSeconds()));
        }
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }
}
