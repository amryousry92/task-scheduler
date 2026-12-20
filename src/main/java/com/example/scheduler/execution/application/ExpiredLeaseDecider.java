package com.example.scheduler.execution.application;

import com.example.scheduler.execution.domain.FailureDecision;

/** Decides what happens to a job whose lease expired, inside the reaper's transaction. */
@FunctionalInterface
public interface ExpiredLeaseDecider {

    FailureDecision decide(int attemptsSoFar, int maxAttempts);
}
