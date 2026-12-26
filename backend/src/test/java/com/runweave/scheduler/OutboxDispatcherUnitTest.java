package com.runweave.scheduler;

import com.runweave.common.config.RunWeaveProperties;
import com.runweave.outbox.OutboxEvent;
import com.runweave.outbox.OutboxEventRepository;
import com.runweave.outbox.WorkerWakeupPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OutboxDispatcherUnitTest {

    private OutboxEventRepository outboxEventRepository;
    private WorkerWakeupPublisher workerWakeupPublisher;
    private OutboxDispatcher outboxDispatcher;

    @BeforeEach
    void setUp() {
        outboxEventRepository = mock(OutboxEventRepository.class);
        workerWakeupPublisher = mock(WorkerWakeupPublisher.class);
        RunWeaveProperties properties = new RunWeaveProperties(
                new RunWeaveProperties.JwtProperties("0123456789abcdef0123456789abcdef", 900, 604800),
                new RunWeaveProperties.WorkerProperties(10, 250, 10_000, 30, 5_000, 60_000),
                new RunWeaveProperties.SchedulerProperties(1000, 15000, 30000, 15000, 250, 10, 120, 50, 50, 50),
                new RunWeaveProperties.RetryProperties(300_000),
                new RunWeaveProperties.RateLimitProperties(false,
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(5, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(10, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(20, 60),
                        new RunWeaveProperties.RateLimitProperties.LimitPolicy(60, 60))
        );
        outboxDispatcher = new OutboxDispatcher(
                outboxEventRepository,
                workerWakeupPublisher,
                properties,
                "sched-unit-1"
        );
    }

    @Test
    void emptyBatchUpdatesLastSuccessfulPollAt() {
        when(outboxEventRepository.claimBatch("sched-unit-1", 120, 10)).thenReturn(List.of());

        assertThat(outboxDispatcher.getLastSuccessfulPollAt()).isNull();
        Instant before = Instant.now();
        outboxDispatcher.dispatchPendingEvents();
        Instant after = Instant.now();

        Instant recorded = outboxDispatcher.getLastSuccessfulPollAt();
        assertThat(recorded).isNotNull();
        assertThat(recorded).isBetween(before, after);
    }

    @Test
    void completedBatchUpdatesLastSuccessfulPollAtOnlyAfterProcessing() {
        OutboxEvent event = readyEvent();
        when(outboxEventRepository.claimBatch("sched-unit-1", 120, 10)).thenReturn(List.of(event));
        when(outboxEventRepository.renewClaim(event.getId(), "sched-unit-1", event.getClaimToken(), 120))
                .thenReturn(1);

        AtomicReference<Instant> pollDuringMarkPublished = new AtomicReference<>(Instant.EPOCH);
        AtomicReference<Instant> markPublishedFinishedAt = new AtomicReference<>();
        when(outboxEventRepository.markPublished(event.getId(), "sched-unit-1", event.getClaimToken()))
                .thenAnswer(inv -> {
                    pollDuringMarkPublished.set(outboxDispatcher.getLastSuccessfulPollAt());
                    markPublishedFinishedAt.set(Instant.now());
                    return 1;
                });

        outboxDispatcher.dispatchPendingEvents();

        assertThat(pollDuringMarkPublished.get()).isNull();
        assertThat(outboxDispatcher.getLastSuccessfulPollAt()).isNotNull();
        assertThat(outboxDispatcher.getLastSuccessfulPollAt()).isAfterOrEqualTo(markPublishedFinishedAt.get());
    }

    @Test
    void unexpectedProcessingExceptionLeavesPreviousPollTimestampUnchanged() {
        when(outboxEventRepository.claimBatch("sched-unit-1", 120, 10)).thenReturn(List.of());
        outboxDispatcher.dispatchPendingEvents();
        Instant previousPollAt = outboxDispatcher.getLastSuccessfulPollAt();
        assertThat(previousPollAt).isNotNull();

        OutboxEvent event = readyEvent();
        when(outboxEventRepository.claimBatch("sched-unit-1", 120, 10)).thenReturn(List.of(event));
        when(outboxEventRepository.renewClaim(event.getId(), "sched-unit-1", event.getClaimToken(), 120))
                .thenThrow(new DataAccessResourceFailureException("db failure during renewal"));

        assertThatThrownBy(() -> outboxDispatcher.dispatchPendingEvents())
                .isInstanceOf(DataAccessResourceFailureException.class);
        assertThat(outboxDispatcher.getLastSuccessfulPollAt()).isEqualTo(previousPollAt);

        when(outboxEventRepository.claimBatch(anyString(), anyInt(), anyInt()))
                .thenThrow(new DataAccessResourceFailureException("db failure during claim"));

        assertThatThrownBy(() -> outboxDispatcher.dispatchPendingEvents())
                .isInstanceOf(DataAccessResourceFailureException.class);
        assertThat(outboxDispatcher.getLastSuccessfulPollAt()).isEqualTo(previousPollAt);
    }

    @Test
    void handledPerEventFailureStillCompletesPollCycleAndUpdatesTimestamp() {
        OutboxEvent invalidEvent = new OutboxEvent();
        ReflectionTestUtils.setField(invalidEvent, "id", UUID.randomUUID());
        invalidEvent.setAggregateType("JOB");
        invalidEvent.setAggregateId(UUID.randomUUID());
        invalidEvent.setEventType("UNSUPPORTED_EVENT");
        invalidEvent.setClaimToken(UUID.randomUUID());
        invalidEvent.setRetryCount(0);
        invalidEvent.setMaxRetries(3);
        invalidEvent.setPayload(Map.of("jobId", UUID.randomUUID().toString()));

        when(outboxEventRepository.claimBatch("sched-unit-1", 120, 10)).thenReturn(List.of(invalidEvent));
        when(outboxEventRepository.renewClaim(invalidEvent.getId(), "sched-unit-1", invalidEvent.getClaimToken(), 120))
                .thenReturn(1);
        when(outboxEventRepository.markFailedAttempt(
                invalidEvent.getId(), "sched-unit-1", invalidEvent.getClaimToken(), 1000L,
                "Unsupported outbox event type: UNSUPPORTED_EVENT"))
                .thenReturn(1);

        outboxDispatcher.dispatchPendingEvents();

        assertThat(outboxDispatcher.getLastSuccessfulPollAt()).isNotNull();
    }

    private static OutboxEvent readyEvent() {
        OutboxEvent event = new OutboxEvent();
        ReflectionTestUtils.setField(event, "id", UUID.randomUUID());
        event.setAggregateType("JOB");
        event.setAggregateId(UUID.randomUUID());
        event.setEventType("JOB_ENQUEUE_READY");
        event.setClaimToken(UUID.randomUUID());
        event.setPayload(Map.of(
                "jobId", UUID.randomUUID().toString(),
                "priority", "NORMAL"
        ));
        return event;
    }
}
