package com.example.scheduler.observability;

import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Refreshes the queue depth gauge from Postgres on a timer, so Prometheus scrapes never hit the database. */
public final class QueueDepthSampler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(QueueDepthSampler.class);

    private final JobRepository jobs;
    private final SchedulerMetrics metrics;
    private final Duration interval;
    private final AtomicBoolean running = new AtomicBoolean();
    private ScheduledExecutorService thread;

    public QueueDepthSampler(JobRepository jobs, SchedulerMetrics metrics, Duration interval) {
        this.jobs = jobs;
        this.metrics = metrics;
        this.interval = interval;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        thread = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("queue-depth").factory());
        thread.scheduleWithFixedDelay(this::sample, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    void sample() {
        try (OpContext ctx = OpContext.withDeadline(interval)) {
            metrics.updateQueueDepth(jobs.queueDepths(ctx));
        } catch (RuntimeException e) {
            log.warn("Queue depth sample failed; keeping the previous values", e);
        }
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
