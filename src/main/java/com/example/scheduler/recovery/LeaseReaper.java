package com.example.scheduler.recovery;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.domain.ReapResult;
import com.example.scheduler.observability.SchedulerMetrics;
import com.example.scheduler.shared.OpContext;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Re-queues jobs whose lease expired (crashed, killed or stalled workers). Runs on every instance;
 * {@code SKIP LOCKED} and the fenced updates make concurrent reapers safe (ADR-001).
 */
public final class LeaseReaper implements SmartLifecycle {

    /** Stops before the worker pool: no point reaping while this instance shuts down. */
    public static final int PHASE = Integer.MAX_VALUE - 500;

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final AttemptService attempts;
    private final ReaperProperties settings;
    private final SchedulerMetrics metrics;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();
    private volatile OpContext lifecycle;
    private ScheduledExecutorService thread;

    public LeaseReaper(AttemptService attempts, ReaperProperties settings) {
        this(attempts, settings, SchedulerMetrics.noop());
    }

    public LeaseReaper(AttemptService attempts, ReaperProperties settings, SchedulerMetrics metrics) {
        this.attempts = attempts;
        this.settings = settings;
        this.metrics = metrics;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        lifecycle = OpContext.background();
        thread = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("lease-reaper").factory());
        long interval = settings.interval().toMillis();
        thread.scheduleWithFixedDelay(this::pass, interval, interval, TimeUnit.MILLISECONDS);
        log.info("Lease reaper started: every {}, batch {}", settings.interval(), settings.batchSize());
    }

    /** One pass: batches until a short batch or {@code maxBatches}. */
    void pass() {
        try {
            for (int i = 0; i < settings.maxBatches() && running.get(); i++) {
                ReapResult result;
                try (OpContext ctx = lifecycle.withTimeout(settings.callTimeout())) {
                    result = attempts.reapExpired(ctx, settings.batchSize());
                }
                retried.addAndGet(result.retried());
                deadLettered.addAndGet(result.deadLettered());
                metrics.leasesExpired(result.retried(), result.deadLettered());
                if (result.total() > 0) {
                    log.info("Reaped {} expired leases: {} re-queued, {} dead-lettered",
                            result.total(), result.retried(), result.deadLettered());
                }
                if (result.total() < settings.batchSize()) {
                    return;
                }
            }
        } catch (RuntimeException e) {
            if (running.get()) {
                log.warn("Reaper pass failed; will retry in {}", settings.interval(), e);
            }
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        lifecycle.cancel(); // stops a batch in flight; its transaction rolls back
        thread.shutdown();
        try {
            if (!thread.awaitTermination(settings.callTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                thread.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Lease reaper stopped: {} re-queued, {} dead-lettered since start", retried.get(), deadLettered.get());
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    public long requeuedTotal() {
        return retried.get();
    }
}
