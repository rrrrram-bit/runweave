package com.runweave.worker;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.redis.RedisKeys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.info.BuildProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Testcontainers
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("worker")
class WorkerRegistrationIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("runweave.jwt.secret", () -> "0123456789abcdef0123456789abcdef");
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired private WorkerRegistrationService registrationService;
    @Autowired private WorkerRepository workerRepository;
    @Autowired private StringRedisTemplate redisTemplate;
    @Autowired private RunWeaveProperties properties;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private ObjectProvider<BuildProperties> buildProperties;

    private TransactionTemplate tx;

    @BeforeEach
    void setUp() {
        tx = new TransactionTemplate(transactionManager);
        Objects.requireNonNull(redisTemplate.getConnectionFactory()).getConnection().serverCommands().flushDb();
    }

    @Test
    void registersWithUniqueIdAndActiveStatusAndHeartbeatUpdatesPostgresAndRedis() throws Exception {
        String workerId = registrationService.getWorkerId();
        assertThat(workerId).contains("-worker-");

        Worker registered = workerRepository.findById(workerId).orElseThrow();
        assertThat(registered.getStatus()).isEqualTo(WorkerStatus.ACTIVE);
        assertThat(registered.getHostname()).isNotBlank();
        assertThat(registered.getMaxConcurrency()).isEqualTo(properties.worker().maxConcurrency());
        assertThat(registered.getVersion()).isNotBlank();
        assertThat(registered.getRegisteredAt()).isNotNull();
        Instant initialHb = registered.getLastHeartbeatAt();

        // Simulate an active job in PostgreSQL; heartbeat must NOT overwrite active_jobs
        tx.executeWithoutResult(s -> workerRepository.incrementActiveJobs(workerId));
        Thread.sleep(20);

        registrationService.sendHeartbeat();

        Worker afterHb = workerRepository.findById(workerId).orElseThrow();
        assertThat(afterHb.getLastHeartbeatAt()).isAfter(initialHb);
        assertThat(afterHb.getActiveJobs()).isEqualTo(1);

        String redisKey = RedisKeys.workerHeartbeat(workerId);
        assertThat(redisTemplate.opsForValue().get(redisKey)).contains(workerId).contains("ACTIVE");
        Long ttlSeconds = redisTemplate.getExpire(redisKey, TimeUnit.SECONDS);
        assertThat(ttlSeconds).isNotNull().isPositive().isLessThanOrEqualTo(30L);

        // Clean up active_jobs for subsequent tests
        tx.executeWithoutResult(s -> workerRepository.decrementActiveJobs(workerId));
    }

    @Test
    void twoInstancesGenerateDistinctWorkerIds() {
        WorkerRegistrationService other = new WorkerRegistrationService(
                workerRepository, redisTemplate, properties, transactionManager, buildProperties);
        assertThat(other.getWorkerId()).isNotEqualTo(registrationService.getWorkerId());
    }

    @Test
    void redisOutageDoesNotCrashRegistrationOrHeartbeat() {
        StringRedisTemplate failingRedis = mock(StringRedisTemplate.class);
        when(failingRedis.opsForValue()).thenThrow(new RedisConnectionFailureException("Redis unavailable"));

        WorkerRegistrationService resilientService = new WorkerRegistrationService(
                workerRepository, failingRedis, properties, transactionManager, buildProperties);

        assertThatCode(resilientService::register).doesNotThrowAnyException();
        assertThatCode(resilientService::sendHeartbeat).doesNotThrowAnyException();

        Worker saved = workerRepository.findById(resilientService.getWorkerId()).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(WorkerStatus.ACTIVE);
    }

    @Test
    void lifecycleTransitionsActiveToDrainingToOfflineOnlyWhenIdle() {
        WorkerRegistrationService lifecycleWorker = new WorkerRegistrationService(
                workerRepository, redisTemplate, properties, transactionManager, buildProperties);
        lifecycleWorker.start();
        String wid = lifecycleWorker.getWorkerId();

        // Simulate 1 active job -> stop() transitions to DRAINING, does NOT force OFFLINE
        tx.executeWithoutResult(s -> workerRepository.incrementActiveJobs(wid));
        lifecycleWorker.stop();

        Worker draining = workerRepository.findById(wid).orElseThrow();
        assertThat(draining.getStatus()).isEqualTo(WorkerStatus.DRAINING);
        assertThat(draining.getActiveJobs()).isEqualTo(1);
        assertThat(lifecycleWorker.markOfflineIfIdle()).isFalse();

        // Once active job finishes (active_jobs == 0), markOfflineIfIdle transitions to OFFLINE
        tx.executeWithoutResult(s -> workerRepository.decrementActiveJobs(wid));
        assertThat(lifecycleWorker.markOfflineIfIdle()).isTrue();

        Worker offline = workerRepository.findById(wid).orElseThrow();
        assertThat(offline.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
        assertThat(offline.getActiveJobs()).isZero();
        assertThat(redisTemplate.hasKey(RedisKeys.workerHeartbeat(wid))).isFalse();
    }

    @Test
    void stopWithCallbackExecutesCallbackDuringNormalShutdown() {
        WorkerRegistrationService lifecycleWorker = new WorkerRegistrationService(
                workerRepository, redisTemplate, properties, transactionManager, buildProperties);
        lifecycleWorker.start();
        String wid = lifecycleWorker.getWorkerId();

        AtomicBoolean callbackExecuted = new AtomicBoolean(false);
        lifecycleWorker.stop(() -> callbackExecuted.set(true));

        assertThat(callbackExecuted).isTrue();
        Worker offline = workerRepository.findById(wid).orElseThrow();
        assertThat(offline.getStatus()).isEqualTo(WorkerStatus.OFFLINE);
    }

    @Test
    void stopWithCallbackExecutesCallbackAndDoesNotMarkOfflineWhenMarkDrainingThrows() {
        WorkerRegistrationService spyWorker = spy(new WorkerRegistrationService(
                workerRepository, redisTemplate, properties, transactionManager, buildProperties));
        spyWorker.start();
        String wid = spyWorker.getWorkerId();

        doThrow(new RuntimeException("Simulated DRAINING failure")).when(spyWorker).markDraining();

        AtomicBoolean callbackExecuted = new AtomicBoolean(false);
        assertThatThrownBy(() -> spyWorker.stop(() -> callbackExecuted.set(true)))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Simulated DRAINING failure");

        assertThat(callbackExecuted).isTrue();
        verify(spyWorker, never()).markOfflineIfIdle();

        Worker persisted = workerRepository.findById(wid).orElseThrow();
        assertThat(persisted.getStatus()).isEqualTo(WorkerStatus.ACTIVE);
        assertThat(persisted.getStatus()).isNotEqualTo(WorkerStatus.OFFLINE);
    }
}
