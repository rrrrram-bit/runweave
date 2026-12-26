package com.runweave.worker;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.runweave.common.config.RunWeaveProperties;
import com.runweave.common.domain.WorkerStatus;
import com.runweave.common.redis.RedisKeys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.info.BuildProperties;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class WorkerRegistrationServiceUnitTest {

    private WorkerRepository workerRepository;
    private StringRedisTemplate redisTemplate;
    private ValueOperations<String, String> valueOps;
    private PlatformTransactionManager transactionManager;
    private CountDownLatch shutdownLatch;
    private AtomicInteger shutdownCallCount;
    private WorkerRegistrationService registrationService;
    private Logger serviceLogger;
    private Level previousLevel;
    private ListAppender<ILoggingEvent> logAppender;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        workerRepository = mock(WorkerRepository.class);
        redisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);

        transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));

        ObjectProvider<BuildProperties> buildProperties = mock(ObjectProvider.class);
        when(buildProperties.getIfAvailable()).thenReturn(null);

        RunWeaveProperties properties = new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(2, 250, 10_000, 30, 50, 600),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 50),
                new RunWeaveProperties.RetryProperties(300_000),
                new RunWeaveProperties.RateLimitProperties(false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60))
        );

        shutdownLatch = new CountDownLatch(1);
        shutdownCallCount = new AtomicInteger(0);
        registrationService = new WorkerRegistrationService(
                workerRepository,
                redisTemplate,
                properties,
                transactionManager,
                buildProperties,
                () -> {
                    shutdownCallCount.incrementAndGet();
                    shutdownLatch.countDown();
                }
        );

        serviceLogger = (Logger) LoggerFactory.getLogger(WorkerRegistrationService.class);
        previousLevel = serviceLogger.getLevel();
        serviceLogger.setLevel(Level.DEBUG);
        logAppender = new ListAppender<>();
        logAppender.start();
        serviceLogger.addAppender(logAppender);
    }

    @AfterEach
    void tearDown() {
        if (serviceLogger != null && logAppender != null) {
            serviceLogger.detachAppender(logAppender);
            serviceLogger.setLevel(previousLevel);
            logAppender.stop();
        }
    }

    @Test
    void sendHeartbeatLogsDebugAndReturnsWhenUnregistered() {
        registrationService.sendHeartbeat();

        verifyNoInteractions(workerRepository);
        assertThat(shutdownCallCount.get()).isZero();
        assertThat(logAppender.list)
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
                    assertThat(event.getFormattedMessage())
                            .contains(registrationService.getWorkerId())
                            .contains("registered=false");
                });
    }

    @Test
    void sendHeartbeatDetectsOfflineStatusAndTriggersControlledShutdownWithoutReactivating() throws Exception {
        registrationService.start();
        clearInvocations(redisTemplate, valueOps);
        logAppender.list.clear();

        String workerId = registrationService.getWorkerId();
        Worker offlineWorker = new Worker();
        offlineWorker.setId(workerId);
        offlineWorker.setStatus(WorkerStatus.OFFLINE);

        when(workerRepository.updateHeartbeat(workerId)).thenReturn(0);
        when(workerRepository.findById(workerId)).thenReturn(Optional.of(offlineWorker));

        registrationService.sendHeartbeat();

        assertThat(shutdownLatch.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(shutdownCallCount.get()).isEqualTo(1);
        assertThat(registrationService.isOfflineDetected()).isTrue();
        assertThat(registrationService.isRegistered()).isFalse();

        verify(workerRepository).findById(workerId);
        verify(redisTemplate).delete(RedisKeys.workerHeartbeat(workerId));
        verifyNoInteractions(valueOps);

        assertThat(logAppender.list)
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.WARN);
                    assertThat(event.getFormattedMessage())
                            .contains(workerId)
                            .contains("updated=0")
                            .contains("OFFLINE");
                })
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.ERROR);
                    assertThat(event.getFormattedMessage())
                            .contains(workerId)
                            .contains("dbStatus=OFFLINE")
                            .contains("controlled shutdown");
                });
    }

    @Test
    void sendHeartbeatTriggersControlledShutdownWhenWorkerRowIsMissing() throws Exception {
        registrationService.start();
        clearInvocations(redisTemplate, valueOps);
        logAppender.list.clear();

        String workerId = registrationService.getWorkerId();
        when(workerRepository.updateHeartbeat(workerId)).thenReturn(0);
        when(workerRepository.findById(workerId)).thenReturn(Optional.empty());

        registrationService.sendHeartbeat();

        assertThat(shutdownLatch.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(shutdownCallCount.get()).isEqualTo(1);
        assertThat(registrationService.isOfflineDetected()).isTrue();
        assertThat(registrationService.isRegistered()).isFalse();
        verifyNoInteractions(valueOps);
        assertThat(logAppender.list)
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.ERROR);
                    assertThat(event.getFormattedMessage())
                            .contains(workerId)
                            .contains("dbStatus=MISSING");
                });
    }

    @Test
    void sendHeartbeatSkipsOfflineShutdownAlarmDuringGracefulStop() {
        String workerId = registrationService.getWorkerId();
        Worker offlineWorker = new Worker();
        offlineWorker.setId(workerId);
        offlineWorker.setStatus(WorkerStatus.OFFLINE);

        when(workerRepository.lockById(workerId)).thenReturn(Optional.of(offlineWorker));
        registrationService.start();
        registrationService.stop();
        clearInvocations(redisTemplate, valueOps);
        logAppender.list.clear();

        when(workerRepository.updateHeartbeat(workerId)).thenReturn(0);
        when(workerRepository.findById(workerId)).thenReturn(Optional.of(offlineWorker));

        registrationService.sendHeartbeat();

        assertThat(shutdownCallCount.get()).isZero();
        assertThat(registrationService.isOfflineDetected()).isFalse();
        assertThat(logAppender.list)
                .noneMatch(event -> event.getLevel().isGreaterOrEqual(Level.WARN));
    }

    @Test
    void sendHeartbeatContinuesUpdatingDuringDrainingShutdown() {
        String workerId = registrationService.getWorkerId();
        Worker activeWorker = new Worker();
        activeWorker.setId(workerId);
        activeWorker.setStatus(WorkerStatus.ACTIVE);
        activeWorker.setActiveJobs(1);

        Worker drainingWorker = new Worker();
        drainingWorker.setId(workerId);
        drainingWorker.setStatus(WorkerStatus.DRAINING);
        drainingWorker.setActiveJobs(1);

        when(workerRepository.markDraining(workerId)).thenReturn(1);
        when(workerRepository.lockById(workerId)).thenReturn(Optional.of(drainingWorker));

        registrationService.start();
        registrationService.stop();
        clearInvocations(redisTemplate, valueOps);
        logAppender.list.clear();

        when(workerRepository.updateHeartbeat(workerId)).thenReturn(1);
        when(workerRepository.findById(workerId)).thenReturn(Optional.of(drainingWorker));

        registrationService.sendHeartbeat();

        assertThat(shutdownCallCount.get()).isZero();
        assertThat(registrationService.isOfflineDetected()).isFalse();
        verify(valueOps).set(eq(RedisKeys.workerHeartbeat(workerId)), anyString(), any());
    }

    @Test
    void sendHeartbeatLogsSuccessAtDebugAndWritesRedisHeartbeat() {
        registrationService.register();
        clearInvocations(redisTemplate, valueOps);
        logAppender.list.clear();

        Worker activeWorker = new Worker();
        activeWorker.setId(registrationService.getWorkerId());
        activeWorker.setStatus(WorkerStatus.ACTIVE);

        when(workerRepository.updateHeartbeat(registrationService.getWorkerId())).thenReturn(1);
        when(workerRepository.findById(registrationService.getWorkerId())).thenReturn(Optional.of(activeWorker));

        registrationService.sendHeartbeat();

        verify(valueOps).set(anyString(), anyString(), any());
        assertThat(registrationService.getLastConfirmedHeartbeatAt()).isNotNull();
        assertThat(logAppender.list)
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
                    assertThat(event.getFormattedMessage())
                            .contains(registrationService.getWorkerId())
                            .contains("updated=1");
                })
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
                    assertThat(event.getFormattedMessage())
                            .contains(registrationService.getWorkerId())
                            .contains("succeeded")
                            .contains("updated=1")
                            .contains("status=ACTIVE");
                });
        assertThat(logAppender.list)
                .noneMatch(event -> event.getLevel().isGreaterOrEqual(Level.WARN));
    }

    @Test
    void sendHeartbeatLogsFullExceptionWithStackTraceAndRethrowsOnDatabaseFailure() {
        registrationService.register();
        clearInvocations(redisTemplate, valueOps);
        logAppender.list.clear();

        DataAccessResourceFailureException failure = new DataAccessResourceFailureException("connection lost");
        when(workerRepository.updateHeartbeat(registrationService.getWorkerId())).thenThrow(failure);

        assertThatThrownBy(() -> registrationService.sendHeartbeat())
                .isSameAs(failure);

        assertThat(shutdownCallCount.get()).isZero();
        assertThat(registrationService.isOfflineDetected()).isFalse();
        verifyNoInteractions(valueOps);
        assertThat(logAppender.list)
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.ERROR);
                    assertThat(event.getFormattedMessage())
                            .contains(registrationService.getWorkerId())
                            .contains("connection lost");
                    assertThat(event.getThrowableProxy()).isNotNull();
                    assertThat(event.getThrowableProxy().getClassName())
                            .isEqualTo(DataAccessResourceFailureException.class.getName());
                });
    }

    @Test
    void sendHeartbeatKeepsRedisFailureSeparateFromDatabaseUpdate() {
        registrationService.register();
        logAppender.list.clear();

        Worker activeWorker = new Worker();
        activeWorker.setId(registrationService.getWorkerId());
        activeWorker.setStatus(WorkerStatus.ACTIVE);

        when(workerRepository.updateHeartbeat(registrationService.getWorkerId())).thenReturn(1);
        when(workerRepository.findById(registrationService.getWorkerId())).thenReturn(Optional.of(activeWorker));
        when(redisTemplate.opsForValue()).thenThrow(new RedisConnectionFailureException("Redis unavailable"));

        assertThatCode(() -> registrationService.sendHeartbeat()).doesNotThrowAnyException();

        verify(workerRepository).updateHeartbeat(eq(registrationService.getWorkerId()));
        assertThat(logAppender.list)
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
                    assertThat(event.getFormattedMessage())
                            .contains("succeeded")
                            .contains("updated=1");
                })
                .anySatisfy(event -> {
                    assertThat(event.getLevel()).isEqualTo(Level.WARN);
                    assertThat(event.getFormattedMessage())
                            .contains(registrationService.getWorkerId())
                            .contains("Redis unavailable");
                });
        assertThat(logAppender.list)
                .noneMatch(event -> event.getLevel() == Level.ERROR);
    }
}
