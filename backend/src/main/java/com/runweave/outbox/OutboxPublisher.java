package com.runweave.outbox;

import com.runweave.common.domain.JobPriority;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Component
public class OutboxPublisher {

    private final OutboxEventRepository outboxEventRepository;

    public OutboxPublisher(OutboxEventRepository outboxEventRepository) {
        this.outboxEventRepository = outboxEventRepository;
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
