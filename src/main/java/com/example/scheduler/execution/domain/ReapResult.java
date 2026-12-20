package com.example.scheduler.execution.domain;

/** Expired leases handled by one reaper pass. */
public record ReapResult(int retried, int deadLettered) {

    public int total() {
        return retried + deadLettered;
    }
}
