package com.example.scheduler.job.domain;

import static com.example.scheduler.job.domain.JobState.CANCELLED;
import static com.example.scheduler.job.domain.JobState.COMPLETED;
import static com.example.scheduler.job.domain.JobState.DEAD_LETTER;
import static com.example.scheduler.job.domain.JobState.PENDING;
import static com.example.scheduler.job.domain.JobState.RETRYING;
import static com.example.scheduler.job.domain.JobState.RUNNING;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class JobStateTest {

    @Test
    void transitionTable() {
        assertThat(PENDING.allowedNext()).containsExactlyInAnyOrder(RUNNING, CANCELLED);
        assertThat(RETRYING.allowedNext()).containsExactlyInAnyOrder(RUNNING, CANCELLED);
        assertThat(RUNNING.allowedNext()).containsExactlyInAnyOrder(COMPLETED, RETRYING, DEAD_LETTER, PENDING, CANCELLED);
        assertThat(DEAD_LETTER.allowedNext()).containsExactly(PENDING);
        assertThat(COMPLETED.allowedNext()).isEmpty();
        assertThat(CANCELLED.allowedNext()).isEmpty();
    }

    @Test
    void onlyRunningCanComplete() {
        for (JobState state : JobState.values()) {
            assertThat(state.canTransitionTo(COMPLETED)).as(state.name()).isEqualTo(state == RUNNING);
        }
    }

    @Test
    void claimableAndTerminal() {
        assertThat(PENDING.isClaimable()).isTrue();
        assertThat(RETRYING.isClaimable()).isTrue();
        assertThat(RUNNING.isClaimable()).isFalse();
        assertThat(DEAD_LETTER.isClaimable()).isFalse();
        assertThat(COMPLETED.isTerminal()).isTrue();
        assertThat(CANCELLED.isTerminal()).isTrue();
        assertThat(DEAD_LETTER.isTerminal()).isFalse();
    }
}
