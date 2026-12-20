package com.example.scheduler.worker;

import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.shared.OpContext;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One job currently executing on this worker. {@code state} is set once: either a stop reason
 * (the handler is cancelled and interrupted) or FINISHING (the outcome is being recorded and later
 * stop requests are ignored).
 */
final class RunningJob {

    enum State { TIMEOUT, LEASE_LOST, SHUTDOWN, CANCELLED, FINISHING }

    private final LeasedJob job;
    private final OpContext context;
    private final AtomicReference<State> state = new AtomicReference<>();
    private volatile long lastRenewedNanos;

    RunningJob(LeasedJob job, Thread thread, OpContext context, long claimedAtNanos) {
        this.job = job;
        this.context = context;
        this.lastRenewedNanos = claimedAtNanos;
        // Deadline or explicit stop: interrupt the handler, unless it already finished.
        context.onCancel(() -> {
            if (state.compareAndSet(null, State.TIMEOUT) || state.get() != State.FINISHING) {
                thread.interrupt();
            }
        });
    }

    /** @return true if this call stopped the job */
    boolean stop(State reason) {
        if (reason == State.FINISHING || !state.compareAndSet(null, reason)) {
            return false;
        }
        context.cancel();
        return true;
    }

    /** Claims the right to record the outcome. Returns the stop reason, or null for a normal finish. */
    State beginFinishing() {
        return state.compareAndSet(null, State.FINISHING) ? null : state.get();
    }

    boolean isFinishing() {
        return state.get() == State.FINISHING;
    }

    LeasedJob job() {
        return job;
    }

    OpContext context() {
        return context;
    }

    long lastRenewedNanos() {
        return lastRenewedNanos;
    }

    void renewedAt(long nanos) {
        lastRenewedNanos = nanos;
    }
}
