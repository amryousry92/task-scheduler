package com.example.scheduler.shared;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class OpContextTest {

    @Test
    void backgroundHasNoDeadlineAndIsNotDone() {
        var ctx = OpContext.background();
        assertThat(ctx.remaining()).isEmpty();
        assertThat(ctx.isDone()).isFalse();
        ctx.throwIfDone();
    }

    @Test
    void cancelRunsHooksOnceAndThrowsCancelled() {
        var ctx = OpContext.background();
        var calls = new AtomicInteger();
        ctx.onCancel(calls::incrementAndGet);

        ctx.cancel();
        ctx.cancel();

        assertThat(calls).hasValue(1);
        assertThat(ctx.isCancelled()).isTrue();
        assertThatThrownBy(ctx::throwIfDone).isInstanceOf(OperationCancelledException.class);
    }

    @Test
    void hookRegisteredAfterCancelRunsImmediately() {
        var ctx = OpContext.background();
        ctx.cancel();
        var calls = new AtomicInteger();
        ctx.onCancel(calls::incrementAndGet);
        assertThat(calls).hasValue(1);
    }

    @Test
    void closedRegistrationDoesNotRun() {
        var ctx = OpContext.background();
        var calls = new AtomicInteger();
        ctx.onCancel(calls::incrementAndGet).close();
        ctx.cancel();
        assertThat(calls).hasValue(0);
    }

    @Test
    void deadlineFiresHooksAndThrowsDeadlineExceeded() throws InterruptedException {
        var fired = new CountDownLatch(1);
        try (var ctx = OpContext.withDeadline(Duration.ofMillis(50))) {
            ctx.onCancel(fired::countDown);
            assertThat(fired.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(ctx.isCancelled()).isFalse();
            assertThatThrownBy(ctx::throwIfDone).isInstanceOf(DeadlineExceededException.class);
        }
    }

    @Test
    void zeroTimeoutIsDoneImmediately() {
        var ctx = OpContext.withDeadline(Duration.ZERO);
        assertThatThrownBy(ctx::throwIfDone).isInstanceOf(DeadlineExceededException.class);
    }

    @Test
    void childInheritsParentCancellation() {
        var parent = OpContext.background();
        var child = parent.withTimeout(Duration.ofMinutes(1));
        parent.cancel();
        assertThatThrownBy(child::throwIfDone).isInstanceOf(OperationCancelledException.class);
    }

    @Test
    void childUsesEarlierDeadline() {
        try (var parent = OpContext.withDeadline(Duration.ofMillis(200));
             var child = parent.withTimeout(Duration.ofMinutes(5))) {
            assertThat(child.remaining()).hasValueSatisfying(r -> assertThat(r).isLessThanOrEqualTo(Duration.ofMillis(200)));
        }
    }

    @Test
    void cancellingChildDoesNotCancelParent() {
        var parent = OpContext.background();
        var child = parent.withTimeout(Duration.ofMinutes(1));
        child.cancel();
        assertThat(parent.isDone()).isFalse();
    }
}
