package com.example.scheduler.recovery;

import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.observability.SchedulerMetrics;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Deletes finished jobs (and, by cascade, their attempts) after the retention period, so the tables
 * do not grow forever. DEAD_LETTER jobs are kept until replayed or handled (ADR-004). Safe on every
 * instance: batches use SKIP LOCKED.
 */
public final class RetentionService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RetentionService.class);
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);

    private final JobRepository jobs;
    private final RetentionProperties settings;
    private final SchedulerMetrics metrics;
    private final AtomicBoolean running = new AtomicBoolean();
    private ScheduledExecutorService thread;

    public RetentionService(JobRepository jobs, RetentionProperties settings, SchedulerMetrics metrics) {
        this.jobs = jobs;
        this.settings = settings;
        this.metrics = metrics;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        thread = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("retention").factory());
        long interval = settings.interval().toMillis();
        thread.scheduleWithFixedDelay(this::pass, interval, interval, TimeUnit.MILLISECONDS);
    }

    /** One pass: batches until a short batch or {@code maxBatches}. Returns rows deleted. */
    public int pass() {
        int total = 0;
        try {
            for (int i = 0; i < settings.maxBatches(); i++) {
                int deleted;
                try (OpContext ctx = OpContext.withDeadline(CALL_TIMEOUT)) {
                    deleted = jobs.deleteFinishedOlderThan(ctx, settings.finishedAfter(), settings.batchSize());
                }
                total += deleted;
                if (deleted < settings.batchSize()) {
                    break;
                }
            }
        } catch (RuntimeException e) {
            log.warn("Retention pass failed after deleting {} jobs; will retry in {}", total, settings.interval(), e);
        }
        if (total > 0) {
            metrics.retentionDeleted(total);
            log.info("Retention deleted {} finished jobs older than {}", total, settings.finishedAfter());
        }
        return total;
    }

    @Override
    public void stop() {
        if (running.compareAndSet(true, false)) {
            thread.shutdownNow();
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
