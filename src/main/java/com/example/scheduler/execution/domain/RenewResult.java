package com.example.scheduler.execution.domain;

import java.util.Set;
import java.util.UUID;

/**
 * @param renewed         leases extended
 * @param lost            leases no longer held: the worker must stop these jobs and drop their results
 * @param cancelRequested renewed jobs whose cancellation was requested
 */
public record RenewResult(Set<UUID> renewed, Set<UUID> lost, Set<UUID> cancelRequested) {

    public RenewResult {
        renewed = Set.copyOf(renewed);
        lost = Set.copyOf(lost);
        cancelRequested = Set.copyOf(cancelRequested);
    }
}
