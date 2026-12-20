package com.example.scheduler.job.domain;

import java.time.Instant;
import java.util.UUID;

/** Read model of a {@code jobs} row. */
public record Job(
        UUID id,
        String queue,
        String jobType,
        int priority,
        String payloadJson,
        String idempotencyKey,
        JobState state,
        Instant runAt,
        int attempts,
        int maxAttempts,
        String leaseOwner,
        long leaseToken,
        Instant leaseExpiresAt,
        String lastOutcome,
        String lastErrorType,
        String lastErrorMessage,
        DeadReason deadReason,
        Instant deadAt,
        Instant createdAt,
        Instant updatedAt) {
}
