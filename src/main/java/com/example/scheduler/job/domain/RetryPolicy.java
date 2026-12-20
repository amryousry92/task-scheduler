package com.example.scheduler.job.domain;

import java.time.Duration;
import java.util.Objects;
import java.util.random.RandomGenerator;

/**
 * Exponential backoff with full jitter: the delay before retry {@code n} is uniform in
 * {@code [0, min(maxDelay, baseDelay * 2^(n-1))]}. Jitter spreads retries out, so jobs that failed
 * together (for example during a downstream outage) do not all come back at the same moment.
 */
public record RetryPolicy(int defaultMaxAttempts, Duration baseDelay, Duration maxDelay) {

    public RetryPolicy {
        Objects.requireNonNull(baseDelay, "baseDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        if (defaultMaxAttempts < 1) {
            throw new IllegalArgumentException("defaultMaxAttempts must be >= 1");
        }
        if (baseDelay.isNegative() || baseDelay.isZero()) {
            throw new IllegalArgumentException("baseDelay must be positive");
        }
        if (maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= baseDelay");
        }
    }

    /** Upper bound of the delay after {@code attemptsSoFar} attempts (1 = first attempt failed). */
    public Duration ceiling(int attemptsSoFar) {
        if (attemptsSoFar < 1) {
            throw new IllegalArgumentException("attemptsSoFar must be >= 1");
        }
        long base = baseDelay.toMillis();
        long max = maxDelay.toMillis();
        long ceiling = base;
        for (int i = 1; i < attemptsSoFar && ceiling < max; i++) {
            ceiling = ceiling > max / 2 ? max : ceiling * 2;
        }
        return Duration.ofMillis(Math.min(ceiling, max));
    }

    public Duration backoff(int attemptsSoFar, RandomGenerator random) {
        long ceiling = ceiling(attemptsSoFar).toMillis();
        long bound = ceiling == Long.MAX_VALUE ? ceiling : ceiling + 1;
        return Duration.ofMillis(random.nextLong(bound));
    }
}
