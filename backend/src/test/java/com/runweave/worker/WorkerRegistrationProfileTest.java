package com.runweave.worker;

import com.runweave.RunWeaveApplication;
import com.runweave.worker.handler.JobHandlerRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class WorkerRegistrationProfileTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Test
    void workerRegistrationLoadsInWorkerAndAllAndAbsentInApiAndScheduler() {
        for (String profile : new String[]{"worker", "all"}) {
            try (ConfigurableApplicationContext ctx = startContext(profile)) {
                assertThat(ctx.getBeansOfType(WorkerRegistrationService.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(WorkerPoller.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(JobHandlerRegistry.class)).hasSize(1);
                assertThat(ctx.getBeansOfType(JobLogService.class)).hasSize(1);
            }
        }

        for (String profile : new String[]{"api", "scheduler"}) {
            try (ConfigurableApplicationContext ctx = startContext(profile)) {
                assertThat(ctx.getBeansOfType(WorkerRegistrationService.class)).isEmpty();
                assertThat(ctx.getBeansOfType(WorkerPoller.class)).isEmpty();
                assertThat(ctx.getBeansOfType(JobHandlerRegistry.class)).isEmpty();
                assertThat(ctx.getBeansOfType(JobLogService.class)).isEmpty();
            }
        }
    }

    @Test
    void rejectsHeartbeatTtlNotGreaterThanHeartbeatInterval() {
        assertThatThrownBy(() -> new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("worker")
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef",
                        "--runweave.worker.heartbeat-interval-ms=30000",
                        "--runweave.worker.heartbeat-ttl-seconds=30"
                ))
                .hasRootCauseInstanceOf(BindValidationException.class);
    }

    @Test
    void rejectsLeaseRenewalIntervalGreaterThanOneThirdOfLeaseDuration() {
        assertThatThrownBy(() -> new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("worker")
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef",
                        "--runweave.worker.lease-renewal-interval-ms=25000",
                        "--runweave.worker.lease-duration-ms=60000"
                ))
                .hasRootCauseInstanceOf(BindValidationException.class);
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
