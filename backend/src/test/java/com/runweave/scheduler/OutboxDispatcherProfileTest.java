package com.runweave.scheduler;

import com.runweave.RunWeaveApplication;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class OutboxDispatcherProfileTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Test
    void outboxDispatcherPresentInSchedulerAndAllProfilesAndAbsentInApiProfile() {
        try (ConfigurableApplicationContext schedulerCtx = startContext("scheduler", WebApplicationType.NONE)) {
            assertThat(schedulerCtx.getBeansOfType(OutboxDispatcher.class)).hasSize(1);
        }

        try (ConfigurableApplicationContext allCtx = startContext("all", WebApplicationType.NONE)) {
            assertThat(allCtx.getBeansOfType(OutboxDispatcher.class)).hasSize(1);
        }

        try (ConfigurableApplicationContext apiCtx = startContext("api", WebApplicationType.NONE)) {
            assertThat(apiCtx.getBeansOfType(OutboxDispatcher.class)).isEmpty();
        }

        try (ConfigurableApplicationContext workerCtx = startContext("worker", WebApplicationType.NONE)) {
            assertThat(workerCtx.getBeansOfType(OutboxDispatcher.class)).isEmpty();
        }
    }

    private ConfigurableApplicationContext startContext(String profile, WebApplicationType webType) {
        return new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles(profile)
                .web(webType)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef"
                );
    }
}
