package com.example.scheduler.execution.domain;

import java.time.Instant;

/** A claimed job with what the worker needs to run it. {@code attempts} includes this attempt. */
public record LeasedJob(
        Lease lease,
        String queue,
        String jobType,
        int priority,
        String payloadJson,
        int attempts,
        int maxAttempts,
        Instant acquiredAt) {
}
