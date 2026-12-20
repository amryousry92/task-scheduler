package com.example.scheduler.job.domain;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * A job to submit.
 *
 * @param payloadJson   JSON document. Compared semantically (jsonb equality) for idempotency checks.
 * @param maxAttempts   null means the configured default
 * @param runAt         null means now (database clock)
 * @param traceContext  propagation headers of the submitter's trace; empty when not traced
 */
public record NewJob(
        String queue,
        String jobType,
        int priority,
        String payloadJson,
        String idempotencyKey,
        Integer maxAttempts,
        Instant runAt,
        Map<String, String> traceContext) {

    public NewJob(String queue, String jobType, int priority, String payloadJson, String idempotencyKey,
                  Integer maxAttempts, Instant runAt) {
        this(queue, jobType, priority, payloadJson, idempotencyKey, maxAttempts, runAt, Map.of());
    }

    public NewJob withTraceContext(Map<String, String> context) {
        return new NewJob(queue, jobType, priority, payloadJson, idempotencyKey, maxAttempts, runAt, context);
    }

    public NewJob {
        traceContext = traceContext == null ? Map.of() : Map.copyOf(traceContext);
        requireText(queue, "queue", 100);
        requireText(jobType, "jobType", 200);
        requireText(idempotencyKey, "idempotencyKey", 200);
        Objects.requireNonNull(payloadJson, "payloadJson");
        if (priority < Short.MIN_VALUE || priority > Short.MAX_VALUE) {
            throw new IllegalArgumentException("priority out of range");
        }
        if (maxAttempts != null && maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
    }

    private static void requireText(String value, String name, int maxLength) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(name + " longer than " + maxLength);
        }
    }
}
