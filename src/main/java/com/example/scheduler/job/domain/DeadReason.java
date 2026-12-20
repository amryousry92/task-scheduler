package com.example.scheduler.job.domain;

/** Why a job ended in {@link JobState#DEAD_LETTER}. Must match {@code jobs_dead_reason_check}. */
public enum DeadReason {
    /** Retryable failures used up {@code max_attempts}. */
    MAX_ATTEMPTS,
    /** The handler declared the failure permanent. */
    NON_RETRYABLE,
    /** Released at shutdown too many times (ADR-003). */
    RELEASE_CAP
}
