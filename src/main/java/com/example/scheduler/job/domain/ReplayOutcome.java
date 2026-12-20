package com.example.scheduler.job.domain;

/** Result of replaying a dead-lettered job. */
public enum ReplayOutcome {
    /** DEAD_LETTER → PENDING with attempts reset. */
    REPLAYED,
    /** The job is not in DEAD_LETTER. */
    NOT_DEAD_LETTERED,
    NOT_FOUND
}
