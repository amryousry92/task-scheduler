package com.example.scheduler.execution.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * A worker's claim on a job. {@code token} is the fencing token: every write after the claim is
 * accepted only while the row still carries this token (ADR-001).
 */
public record Lease(UUID jobId, long token, String owner, Instant expiresAt) {

    public Lease {
        Objects.requireNonNull(jobId, "jobId");
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(expiresAt, "expiresAt");
    }
}
