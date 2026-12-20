package com.example.scheduler.execution.domain;

import java.time.Instant;
import java.util.Map;

/**
 * A claimed job with what the worker needs to run it. {@code attempts} includes this attempt.
 * {@code traceContext} holds the submitter's propagation headers (empty when not traced).
 */
public record LeasedJob(
        Lease lease,
        String queue,
        String jobType,
        int priority,
        String payloadJson,
        int attempts,
        int maxAttempts,
        Instant acquiredAt,
        Map<String, String> traceContext) {

    public LeasedJob {
        traceContext = traceContext == null ? Map.of() : Map.copyOf(traceContext);
    }
}
