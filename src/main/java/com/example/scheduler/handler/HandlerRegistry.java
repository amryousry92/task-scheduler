package com.example.scheduler.handler;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Job type → handler. Duplicate job types fail at startup. */
public final class HandlerRegistry {

    private final Map<String, JobHandler> byType;

    public HandlerRegistry(Collection<? extends JobHandler> handlers) {
        Map<String, JobHandler> map = new HashMap<>();
        for (JobHandler handler : handlers) {
            JobHandler previous = map.putIfAbsent(handler.jobType(), handler);
            if (previous != null) {
                throw new IllegalStateException("two handlers for job type '%s': %s and %s"
                        .formatted(handler.jobType(), previous.getClass().getName(), handler.getClass().getName()));
            }
        }
        this.byType = Map.copyOf(map);
    }

    public Optional<JobHandler> find(String jobType) {
        return Optional.ofNullable(byType.get(jobType));
    }

    public int size() {
        return byType.size();
    }
}
