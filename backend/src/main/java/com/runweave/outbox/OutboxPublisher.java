package com.runweave.outbox;

import com.runweave.common.domain.JobPriority;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Component
public class OutboxPublisher {

    private final OutboxEventRepository outboxEventRepository;
    private final WorkerWakeupPublisher workerWakeupPublisher;

    public OutboxPublisher(OutboxEventRepository outboxEventRepository) {
        this(outboxEventRepository, null);
    }

    @Autowired
    public OutboxPublisher(OutboxEventRepository outboxEventRepository,
                           WorkerWakeupPublisher workerWakeupPublisher) {
        this.outboxEventRepository = Objects.requireNonNull(
                outboxEventRepository, "outboxEventRepository must not be null");
        this.workerWakeupPublisher = workerWakeupPublisher;
    }

    public void enqueueReady(UUID jobId, JobPriority priority, String eventType) {
        OutboxEvent event = new OutboxEvent();
        event.setAggregateType("JOB");
        event.setAggregateId(jobId);
        event.setEventType(eventType);
        event.setPayload(Map.of(
                "jobId", jobId.toString(),
                "priority", priority.name()
        ));
        outboxEventRepository.save(event);
        if (workerWakeupPublisher != null) {
            workerWakeupPublisher.publishWakeupAfterCommit();
        }
    }

    public void enqueueDelayed(UUID jobId, JobPriority priority, Instant nextRunAt) {
        OutboxEvent event = new OutboxEvent();
        event.setAggregateType("JOB");
        event.setAggregateId(jobId);
        event.setEventType("JOB_ENQUEUE_DELAYED");
        event.setPayload(Map.of(
                "jobId", jobId.toString(),
                "priority", priority.name(),
                "nextRunAtEpochMs", nextRunAt.toEpochMilli()
        ));
        outboxEventRepository.save(event);
    }
}
