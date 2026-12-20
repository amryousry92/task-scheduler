package com.example.scheduler.job.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(5, Duration.ofSeconds(1), Duration.ofSeconds(60));

    @Test
    void ceilingDoublesUntilMax() {
        assertThat(policy.ceiling(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(policy.ceiling(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(policy.ceiling(3)).isEqualTo(Duration.ofSeconds(4));
        assertThat(policy.ceiling(7)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void ceilingDoesNotOverflowForHugeAttemptCounts() {
        assertThat(policy.ceiling(Integer.MAX_VALUE)).isEqualTo(Duration.ofSeconds(60));
        var huge = new RetryPolicy(1, Duration.ofDays(1), Duration.ofMillis(Long.MAX_VALUE));
        assertThat(huge.ceiling(200).toMillis()).isPositive();
    }

    @Test
    void backoffStaysWithinZeroAndCeiling() {
        var random = new SplittableRandom(42);
        for (int attempt = 1; attempt <= 10; attempt++) {
            Duration ceiling = policy.ceiling(attempt);
            for (int i = 0; i < 1_000; i++) {
                assertThat(policy.backoff(attempt, random)).isBetween(Duration.ZERO, ceiling);
            }
        }
    }

    @Test
    void backoffIsJittered() {
        var random = new SplittableRandom(7);
        long distinct = java.util.stream.IntStream.range(0, 100)
                .mapToObj(i -> policy.backoff(6, random))
                .distinct()
                .count();
        assertThat(distinct).isGreaterThan(50);
    }

    @Test
    void rejectsInvalidConfig() {
        assertThatThrownBy(() -> new RetryPolicy(0, Duration.ofSeconds(1), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(1, Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(1, Duration.ofSeconds(2), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> policy.ceiling(0)).isInstanceOf(IllegalArgumentException.class);
    }
}
