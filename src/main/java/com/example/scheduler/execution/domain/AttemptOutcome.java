package com.example.scheduler.execution.domain;

/** How an attempt ended. Must match {@code job_attempts_outcome_check}. */
public enum AttemptOutcome {
    COMPLETED,
    FAILED_RETRYABLE,
    FAILED_PERMANENT,
    LEASE_EXPIRED,
    RELEASED,
    CANCELLED
}
