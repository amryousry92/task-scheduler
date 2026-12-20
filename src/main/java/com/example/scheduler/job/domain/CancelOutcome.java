package com.example.scheduler.job.domain;

/** Result of a cancel request. */
public enum CancelOutcome {
    /** Was PENDING or RETRYING: now CANCELLED. */
    CANCELLED,
    /** Is RUNNING: flagged; the worker stops the handler at its next heartbeat and records CANCELLED. */
    CANCEL_REQUESTED,
    /** COMPLETED, CANCELLED or DEAD_LETTER: nothing to cancel. */
    NOT_CANCELLABLE,
    NOT_FOUND
}
