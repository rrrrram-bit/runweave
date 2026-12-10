package com.runweave.outbox;

import com.runweave.common.domain.OutboxStatus;
import com.runweave.common.exception.BadRequestException;
import com.runweave.common.exception.ConflictException;
import com.runweave.common.exception.ResourceNotFoundException;
import org.springframework.context.annotation.Profile;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Service
@Profile({"api", "all"})
public class OutboxAdminService {

    private final OutboxEventRepository outboxEventRepository;

    public OutboxAdminService(OutboxEventRepository outboxEventRepository) {
        this.outboxEventRepository = Objects.requireNonNull(outboxEventRepository, "outboxEventRepository must not be null");
    }

    @Transactional(readOnly = true)
    public OutboxAdminDtos.OutboxPage listEvents(OutboxStatus status, int page, int size) {
        if (page < 0) {
            throw new BadRequestException("invalid-pagination", "page must be greater than or equal to 0");
        }
        if (size < 1 || size > 100) {
            throw new BadRequestException("invalid-pagination", "size must be between 1 and 100");
        }

        PageRequest pageable = PageRequest.of(page, size);
        Page<OutboxEvent> result = status != null
                ? outboxEventRepository.findByStatusOrderByCreatedAtDescIdAsc(status, pageable)
                : outboxEventRepository.findAllByOrderByCreatedAtDescIdAsc(pageable);

        List<OutboxAdminDtos.OutboxEventResponse> events = result.getContent()
                .stream()
                .map(OutboxAdminDtos.OutboxEventResponse::from)
                .toList();

        return new OutboxAdminDtos.OutboxPage(
                events,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.hasNext()
        );
    }

    @Transactional(readOnly = true)
    public OutboxAdminDtos.OutboxEventResponse getEvent(UUID eventId) {
        OutboxEvent event = outboxEventRepository.findById(eventId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found"));
        return OutboxAdminDtos.OutboxEventResponse.from(event);
    }

    @Transactional
    public OutboxAdminDtos.OutboxRetryResponse retryEvent(UUID eventId) {
        OutboxEvent locked = outboxEventRepository.lockByIdForUpdate(eventId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found"));

        if (locked.getStatus() != OutboxStatus.FAILED) {
            throw new ConflictException("Only FAILED outbox events can be retried");
        }
        if (locked.getClaimToken() != null
                || locked.getLockedBy() != null
                || locked.getLockedUntil() != null) {
            throw new ConflictException("Outbox event has unexpected claim metadata");
        }

        Instant nextAttemptAt = outboxEventRepository.retryFailedEvent(eventId)
                .orElseThrow(() -> new ConflictException("Outbox event is no longer eligible for retry"));

        return new OutboxAdminDtos.OutboxRetryResponse(
                eventId,
                OutboxStatus.PENDING,
                0,
                nextAttemptAt
        );
    }
}
