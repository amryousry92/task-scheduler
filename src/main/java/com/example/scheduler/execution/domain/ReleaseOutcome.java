package com.example.scheduler.execution.domain;

/** Result of handing a lease back at shutdown. */
public enum ReleaseOutcome {
    /** Back to PENDING, attempt refunded. */
    RELEASED,
    /** Released too many times: moved to DEAD_LETTER with reason RELEASE_CAP. */
    DEAD_LETTERED,
    /** The lease was no longer held; nothing written. */
    LOST
}
