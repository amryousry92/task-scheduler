package com.example.scheduler.observability;

import com.example.scheduler.job.domain.QueueDepth;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Scheduler metrics. Prometheus names (Micrometer adds unit and {@code _total} suffixes):
 * <ul>
 *   <li>{@code scheduler_queue_depth{queue,state}}: jobs per queue and state, sampled from Postgres</li>
 *   <li>{@code scheduler_job_duration_seconds{queue,job_type,outcome}}: histogram per attempt</li>
 *   <li>{@code scheduler_job_retries_total{queue,job_type,cause}}: attempts scheduled for retry</li>
 *   <li>{@code scheduler_job_dead_lettered_total{queue,reason}}: dead-letterings decided by workers</li>
 *   <li>{@code scheduler_lease_expirations_total{outcome}}: expired leases handled by the reaper</li>
 *   <li>{@code scheduler_lease_lost_total{queue,reason}}: leases a worker lost while running the job</li>
 *   <li>{@code scheduler_jobs_claimed_total{queue}}, {@code scheduler_worker_active_jobs}</li>
 *   <li>{@code scheduler_retention_deleted_total}: finished jobs deleted by retention</li>
 * </ul>
 * Tags are bounded: queues come from config, job types from registered handlers.
 */
public final class SchedulerMetrics {

    private final MeterRegistry registry;
    private final MultiGauge queueDepth;
    private final Map<List<String>, Long> lastDepth = new LinkedHashMap<>();

    public SchedulerMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.queueDepth = MultiGauge.builder("scheduler.queue.depth")
                .description("Jobs per queue and state")
                .baseUnit("jobs")
                .register(registry);
    }

    /** Metrics that go nowhere, for tests and tools. */
    public static SchedulerMetrics noop() {
        return new SchedulerMetrics(new CompositeMeterRegistry());
    }

    public void jobFinished(String queue, String jobType, String outcome, long durationNanos) {
        Timer.builder("scheduler.job.duration")
                .description("Time a handler ran for one attempt, by outcome")
                .tags("queue", queue, "job_type", jobType, "outcome", outcome)
                .publishPercentileHistogram()
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS);
    }

    public void retryScheduled(String queue, String jobType, String cause) {
        counter("scheduler.job.retries", "Attempts that failed and were scheduled for retry",
                "queue", queue, "job_type", jobType, "cause", cause).increment();
    }

    public void deadLettered(String queue, String reason) {
        counter("scheduler.job.dead_lettered", "Jobs moved to dead letter by a worker",
                "queue", queue, "reason", reason).increment();
    }

    public void claimed(String queue, int count) {
        if (count > 0) {
            counter("scheduler.jobs.claimed", "Jobs claimed by this worker", "queue", queue).increment(count);
        }
    }

    public void leaseLost(String queue, String reason) {
        counter("scheduler.lease.lost", "Leases lost while the job was running", "queue", queue, "reason", reason)
                .increment();
    }

    public void leasesExpired(int requeued, int deadLettered) {
        if (requeued > 0) {
            counter("scheduler.lease.expirations", "Expired leases handled by the reaper", "outcome", "requeued")
                    .increment(requeued);
        }
        if (deadLettered > 0) {
            counter("scheduler.lease.expirations", "Expired leases handled by the reaper", "outcome", "dead_lettered")
                    .increment(deadLettered);
        }
    }

    public void retentionDeleted(int count) {
        counter("scheduler.retention.deleted", "Finished jobs deleted by retention").increment(count);
    }

    public void activeJobsGauge(Supplier<Number> activeJobs) {
        Gauge.builder("scheduler.worker.active_jobs", activeJobs)
                .description("Jobs running on this worker")
                .register(registry);
    }

    /** Replaces the queue depth series. Queue/state pairs seen before but now empty report 0. */
    public synchronized void updateQueueDepth(Collection<QueueDepth> depths) {
        lastDepth.replaceAll((key, value) -> 0L);
        for (QueueDepth depth : depths) {
            lastDepth.put(List.of(depth.queue(), depth.state().name()), depth.count());
        }
        List<MultiGauge.Row<?>> rows = new ArrayList<>();
        lastDepth.forEach((key, count) ->
                rows.add(MultiGauge.Row.of(Tags.of("queue", key.get(0), "state", key.get(1)), count)));
        queueDepth.register(rows, true);
    }

    private Counter counter(String name, String description, String... tags) {
        return Counter.builder(name).description(description).tags(tags).register(registry);
    }
}
