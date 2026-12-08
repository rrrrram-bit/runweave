package com.runweave.worker.handler;

import com.runweave.common.domain.JobType;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Resolves {@link JobHandler} implementations by {@link JobType} and prevents duplicate registrations.
 */
@Component
@Profile({"worker", "all"})
public class JobHandlerRegistry {

    private final Map<JobType, JobHandler> handlersByType;

    public JobHandlerRegistry(List<JobHandler> handlers) {
        Objects.requireNonNull(handlers, "handlers must not be null");
        EnumMap<JobType, JobHandler> map = new EnumMap<>(JobType.class);
        for (JobHandler handler : handlers) {
            Objects.requireNonNull(handler, "handler must not be null");
            JobType type = Objects.requireNonNull(handler.getSupportedType(),
                    "Handler " + handler.getClass().getName() + " returned null supportedType");
            JobHandler existing = map.putIfAbsent(type, handler);
            if (existing != null) {
                throw new IllegalStateException(
                        "Duplicate JobHandler registered for job type " + type + ": "
                                + existing.getClass().getName() + " and " + handler.getClass().getName());
            }
        }
        this.handlersByType = Collections.unmodifiableMap(map);
    }

    public JobHandler getHandler(JobType jobType) {
        if (jobType == null) {
            throw new UnsupportedJobTypeException(null);
        }
        JobHandler handler = handlersByType.get(jobType);
        if (handler == null) {
            throw new UnsupportedJobTypeException(jobType);
        }
        return handler;
    }

    public boolean supports(JobType jobType) {
        return jobType != null && handlersByType.containsKey(jobType);
    }

    public Set<JobType> getSupportedTypes() {
        return Collections.unmodifiableSet(handlersByType.keySet());
    }
}

