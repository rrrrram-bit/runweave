package com.runweave;

import com.runweave.auth.AuthController;
import com.runweave.job.JobController;
import com.runweave.job.ScheduleController;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class RuntimeProfileIsolationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Test
    void schedulerProfileDoesNotLoadWebControllers() {
        try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("scheduler")
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef"
                )) {
            assertThat(ctx.getBeansOfType(AuthController.class)).isEmpty();
            assertThat(ctx.getBeansOfType(JobController.class)).isEmpty();
            assertThat(ctx.getBeansOfType(ScheduleController.class)).isEmpty();
        }
    }

    @Test
    void workerProfileDoesNotLoadWebControllers() {
        try (ConfigurableApplicationContext ctx = new SpringApplicationBuilder(RunWeaveApplication.class)
                .profiles("worker")
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--runweave.jwt.secret=0123456789abcdef0123456789abcdef"
                )) {
            assertThat(ctx.getBeansOfType(AuthController.class)).isEmpty();
            assertThat(ctx.getBeansOfType(JobController.class)).isEmpty();
            assertThat(ctx.getBeansOfType(ScheduleController.class)).isEmpty();
        }
    }
}
