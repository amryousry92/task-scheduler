package com.example.scheduler.job.domain;

import java.util.UUID;

/** The idempotency key is already used in this queue by a job with a different payload. */
public class IdempotencyConflictException extends RuntimeException {

    private final UUID existingJobId;

    public IdempotencyConflictException(String queue, String idempotencyKey, UUID existingJobId) {
        super("idempotency key '%s' in queue '%s' is already used with a different payload"
                .formatted(idempotencyKey, queue));
        this.existingJobId = existingJobId;
    }

    public UUID existingJobId() {
        return existingJobId;
    }
}
