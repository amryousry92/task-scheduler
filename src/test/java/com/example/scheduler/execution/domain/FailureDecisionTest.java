package com.example.scheduler.execution.domain;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.execution.domain.FailureDecision.DeadLetter;
import com.example.scheduler.execution.domain.FailureDecision.Retry;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.RetryPolicy;
import java.time.Duration;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class FailureDecisionTest {

    private final RetryPolicy policy = new RetryPolicy(3, Duration.ofSeconds(1), Duration.ofMinutes(1));
    private final SplittableRandom random = new SplittableRandom(1);

    @Test
    void retryableWithAttemptsLeftRetriesWithinCeiling() {
        var decision = FailureDecision.decide(2, 3, true, policy, random);
        assertThat(decision).isInstanceOfSatisfying(Retry.class,
                r -> assertThat(r.delay()).isBetween(Duration.ZERO, policy.ceiling(2)));
    }

    @Test
    void lastAttemptGoesToDeadLetter() {
        assertThat(FailureDecision.decide(3, 3, true, policy, random))
                .isEqualTo(new DeadLetter(DeadReason.MAX_ATTEMPTS));
    }

    @Test
    void nonRetryableGoesToDeadLetterOnFirstAttempt() {
        assertThat(FailureDecision.decide(1, 3, false, policy, random))
                .isEqualTo(new DeadLetter(DeadReason.NON_RETRYABLE));
    }

    @Test
    void jobMaxAttemptsWinsOverPolicyDefault() {
        assertThat(FailureDecision.decide(3, 10, true, policy, random)).isInstanceOf(Retry.class);
    }
}
