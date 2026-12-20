package com.example.scheduler.shared;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deadline and cancellation signal passed as the first argument to every call that leaves the
 * process. Cancelling, or reaching the deadline, runs the registered hooks (for example
 * {@code Statement.cancel()}). Child contexts inherit cancellation and the earlier deadline.
 */
public final class OpContext implements AutoCloseable {

    private static final ScheduledThreadPoolExecutor TIMER = createTimer();
    private static final long NO_DEADLINE = Long.MAX_VALUE;

    private enum Done { CANCELLED, DEADLINE_EXCEEDED }

    /** Handle returned by {@link #onCancel}; closing it removes the hook. */
    @FunctionalInterface
    public interface Registration extends AutoCloseable {
        @Override
        void close();
    }

    private final long deadlineNanos;
    private final AtomicReference<Done> done = new AtomicReference<>();
    private final Set<Runnable> hooks = ConcurrentHashMap.newKeySet();
    private final ScheduledFuture<?> timer;
    private final Registration parentLink;

    private OpContext(long deadlineNanos, OpContext parent) {
        this.deadlineNanos = deadlineNanos;
        this.parentLink = parent == null ? () -> { } : parent.onCancel(() -> finish(parent.done.get()));
        if (deadlineNanos == NO_DEADLINE) {
            this.timer = null;
        } else {
            long delay = deadlineNanos - System.nanoTime();
            this.timer = delay > 0
                    ? TIMER.schedule(() -> finish(Done.DEADLINE_EXCEEDED), delay, TimeUnit.NANOSECONDS)
                    : null;
            if (delay <= 0) {
                finish(Done.DEADLINE_EXCEEDED);
            }
        }
    }

    /** A root context with no deadline. It can still be cancelled. */
    public static OpContext background() {
        return new OpContext(NO_DEADLINE, null);
    }

    /** A root context that expires after {@code timeout}. */
    public static OpContext withDeadline(Duration timeout) {
        return new OpContext(deadlineAfter(timeout), null);
    }

    /** A child that expires after {@code timeout}, or earlier if this context does. */
    public OpContext withTimeout(Duration timeout) {
        return new OpContext(Math.min(deadlineNanos, deadlineAfter(timeout)), this);
    }

    public void cancel() {
        finish(Done.CANCELLED);
    }

    public boolean isDone() {
        if (done.get() == null && System.nanoTime() >= deadlineNanos) {
            finish(Done.DEADLINE_EXCEEDED);
        }
        return done.get() != null;
    }

    public boolean isCancelled() {
        return isDone() && done.get() == Done.CANCELLED;
    }

    /** Time left before the deadline, or empty when there is none. Never negative. */
    public Optional<Duration> remaining() {
        if (deadlineNanos == NO_DEADLINE) {
            return Optional.empty();
        }
        return Optional.of(Duration.ofNanos(Math.max(0, deadlineNanos - System.nanoTime())));
    }

    public void throwIfDone() {
        if (isDone()) {
            throw doneException(null);
        }
    }

    /** The exception that matches why this context finished. Only valid once {@link #isDone()}. */
    public RuntimeException doneException(Throwable cause) {
        return switch (done.get()) {
            case CANCELLED -> new OperationCancelledException(cause);
            case DEADLINE_EXCEEDED -> new DeadlineExceededException(cause);
            case null -> throw new IllegalStateException("context is not done");
        };
    }

    /**
     * Runs {@code hook} when this context is cancelled or expires. Runs it right away if that
     * already happened.
     */
    public Registration onCancel(Runnable hook) {
        hooks.add(hook);
        if (isDone() && hooks.remove(hook)) {
            hook.run();
            return () -> { };
        }
        return () -> hooks.remove(hook);
    }

    /** Releases the timer and the link to the parent. Does not cancel. */
    @Override
    public void close() {
        if (timer != null) {
            timer.cancel(false);
        }
        parentLink.close();
    }

    private void finish(Done reason) {
        if (reason == null || !done.compareAndSet(null, reason)) {
            return;
        }
        if (timer != null) {
            timer.cancel(false);
        }
        for (Runnable hook : hooks) {
            if (hooks.remove(hook)) {
                try {
                    hook.run();
                } catch (RuntimeException ignored) {
                    // one failing hook must not stop the others
                }
            }
        }
    }

    private static long deadlineAfter(Duration timeout) {
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long now = System.nanoTime();
        long nanos = timeout.compareTo(Duration.ofDays(365)) > 0 ? Duration.ofDays(365).toNanos() : timeout.toNanos();
        return now + nanos;
    }

    private static ScheduledThreadPoolExecutor createTimer() {
        var executor = new ScheduledThreadPoolExecutor(1,
                Thread.ofPlatform().daemon().name("opcontext-timer").factory());
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }
}
