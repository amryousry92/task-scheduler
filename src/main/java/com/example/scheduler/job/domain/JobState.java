package com.example.scheduler.job.domain;

import java.util.EnumSet;
import java.util.Set;

/**
 * Job lifecycle. Values must match the {@code jobs_state_check} constraint in the schema.
 *
 * <pre>
 * PENDING ──┐
 *           ├─► RUNNING ─► COMPLETED
 * RETRYING ─┘      │
 *    ▲             ├─► RETRYING      (retryable failure or expired lease, attempts left)
 *    └─────────────┤
 *                  ├─► DEAD_LETTER   (non-retryable, attempts exhausted, release cap)
 *                  ├─► PENDING       (released at shutdown, attempt refunded)
 *                  └─► CANCELLED
 * DEAD_LETTER ─► PENDING             (redrive / replay)
 * </pre>
 */
public enum JobState {
    PENDING,
    RETRYING,
    RUNNING,
    COMPLETED,
    DEAD_LETTER,
    CANCELLED;

    public Set<JobState> allowedNext() {
        return switch (this) {
            case PENDING, RETRYING -> EnumSet.of(RUNNING, CANCELLED);
            case RUNNING -> EnumSet.of(COMPLETED, RETRYING, DEAD_LETTER, PENDING, CANCELLED);
            case DEAD_LETTER -> EnumSet.of(PENDING);
            case COMPLETED, CANCELLED -> EnumSet.noneOf(JobState.class);
        };
    }

    public boolean canTransitionTo(JobState next) {
        return allowedNext().contains(next);
    }

    /** States a worker may claim. */
    public boolean isClaimable() {
        return this == PENDING || this == RETRYING;
    }

    public boolean isTerminal() {
        return allowedNext().isEmpty();
    }
}
