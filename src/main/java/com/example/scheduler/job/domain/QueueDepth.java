package com.example.scheduler.job.domain;

/** Number of jobs in one queue and state. */
public record QueueDepth(String queue, JobState state, long count) {
}
