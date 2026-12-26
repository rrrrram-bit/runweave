package com.runweave.common.config;

import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

class HikariPoolSizingConfigTest {

    private static final int POSTGRES_DEFAULT_MAX_CONNECTIONS = 100;
    private static final int MIN_RESERVED_HEADROOM = 20;
    private static final Pattern PLACEHOLDER_INT = Pattern.compile("\\$\\{[^:}]+:-(\\d+)}");

    @Test
    @SuppressWarnings("unchecked")
    void applicationDefaultsAreBoundedForMultiServiceDeployment() throws IOException {
        Path appYml = resolveRepoFile("backend/src/main/resources/application.yml", "src/main/resources/application.yml");
        Map<String, Object> root = new Yaml().load(Files.readString(appYml));
        Map<String, Object> spring = (Map<String, Object>) root.get("spring");
        Map<String, Object> datasource = (Map<String, Object>) spring.get("datasource");
        Map<String, Object> hikari = (Map<String, Object>) datasource.get("hikari");

        int maxPool = extractDefaultInt(String.valueOf(hikari.get("maximum-pool-size")));
        int minIdle = extractDefaultInt(String.valueOf(hikari.get("minimum-idle")));

        assertThat(minIdle).isPositive().isLessThanOrEqualTo(maxPool);
        assertThat(maxPool).isLessThanOrEqualTo(15);
    }

    @Test
    @SuppressWarnings("unchecked")
    void composeDefaultPoolSizingLeavesHeadroomBelowPostgresMaxConnectionsForFourWorkers() throws IOException {
        Path composePath = resolveRepoFile("docker-compose.yml", "../docker-compose.yml");
        Map<String, Object> root = new Yaml().load(Files.readString(composePath));
        Map<String, Object> services = (Map<String, Object>) root.get("services");

        int apiMax = serviceDefaultPool(services, "api", "HIKARI_MAX_POOL_SIZE");
        int apiMin = serviceDefaultPool(services, "api", "HIKARI_MIN_IDLE");
        int schedMax = serviceDefaultPool(services, "scheduler", "HIKARI_MAX_POOL_SIZE");
        int schedMin = serviceDefaultPool(services, "scheduler", "HIKARI_MIN_IDLE");
        int workerMax = serviceDefaultPool(services, "worker", "HIKARI_MAX_POOL_SIZE");
        int workerMin = serviceDefaultPool(services, "worker", "HIKARI_MIN_IDLE");

        assertThat(apiMin).isPositive().isLessThanOrEqualTo(apiMax);
        assertThat(schedMin).isPositive().isLessThanOrEqualTo(schedMax);
        assertThat(workerMin).isPositive().isLessThanOrEqualTo(workerMax);

        int totalWithFourWorkers = apiMax + schedMax + (4 * workerMax);
        assertThat(totalWithFourWorkers).isLessThanOrEqualTo(POSTGRES_DEFAULT_MAX_CONNECTIONS - MIN_RESERVED_HEADROOM);
    }

    @SuppressWarnings("unchecked")
    private static int serviceDefaultPool(Map<String, Object> services, String serviceName, String envVar) {
        Map<String, Object> service = (Map<String, Object>) services.get(serviceName);
        Map<String, Object> env = (Map<String, Object>) service.get("environment");
        return extractDefaultInt(String.valueOf(env.get(envVar)));
    }

    private static int extractDefaultInt(String raw) {
        Matcher composeMatcher = PLACEHOLDER_INT.matcher(raw);
        if (composeMatcher.matches()) {
            return Integer.parseInt(composeMatcher.group(1));
        }
        int colonIdx = raw.lastIndexOf(':');
        if (colonIdx > 0 && raw.endsWith("}")) {
            return Integer.parseInt(raw.substring(colonIdx + 1, raw.length() - 1));
        }
        return Integer.parseInt(raw);
    }

    private static Path resolveRepoFile(String primary, String fallback) {
        Path direct = Path.of(primary);
        if (Files.exists(direct)) {
            return direct;
        }
        Path alt = Path.of(fallback);
        if (Files.exists(alt)) {
            return alt;
        }
        throw new IllegalStateException("Cannot locate repository file " + primary);
    }
}
