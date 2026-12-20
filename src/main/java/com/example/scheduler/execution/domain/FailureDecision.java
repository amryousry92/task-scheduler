package com.example.scheduler.execution.domain;

import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.RetryPolicy;
import java.time.Duration;
import java.util.random.RandomGenerator;

/** What happens to a job after a failed attempt. */
public sealed interface FailureDecision {

    record Retry(Duration delay) implements FailureDecision {
    }

    record DeadLetter(DeadReason reason) implements FailureDecision {
    }

    /**
     * @param attemptsSoFar attempts including the one that just failed (counted at claim time)
     */
    static FailureDecision decide(int attemptsSoFar, int maxAttempts, boolean retryable,
                                  RetryPolicy policy, RandomGenerator random) {
        if (!retryable) {
            return new DeadLetter(DeadReason.NON_RETRYABLE);
        }
        if (attemptsSoFar >= maxAttempts) {
            return new DeadLetter(DeadReason.MAX_ATTEMPTS);
        }
        return new Retry(policy.backoff(attemptsSoFar, random));
    }
}
