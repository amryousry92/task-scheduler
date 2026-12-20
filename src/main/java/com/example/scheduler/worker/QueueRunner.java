package com.example.scheduler.worker;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.observability.SchedulerMetrics;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Poll loop for one queue. Permits are taken before claiming and a claim asks for at most the free
 * permits, so the worker never holds a lease it has no capacity to run (ADR-003).
 */
final class QueueRunner implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(QueueRunner.class);
    private static final long PERMIT_WAIT_MS = 200;

    private final WorkerProperties.Queue queue;
    private final WorkerProperties settings;
    private final AttemptService attempts;
    private final JobExecutor executor;
    private final String workerId;
    private final CountDownLatch stopSignal;
    private final AtomicInteger activeJobs;
    private final Semaphore permits;
    private final SchedulerMetrics metrics;

    QueueRunner(WorkerProperties.Queue queue, WorkerProperties settings, AttemptService attempts,
                JobExecutor executor, String workerId, CountDownLatch stopSignal, AtomicInteger activeJobs,
                SchedulerMetrics metrics) {
        this.queue = queue;
        this.settings = settings;
        this.attempts = attempts;
        this.executor = executor;
        this.workerId = workerId;
        this.stopSignal = stopSignal;
        this.activeJobs = activeJobs;
        this.permits = new Semaphore(queue.concurrency());
        this.metrics = metrics;
    }

    @Override
    public void run() {
        Duration idle = settings.pollIntervalMin();
        while (!stopped()) {
            int free = acquireFreePermits();
            if (free == 0) {
                continue;
            }
            List<LeasedJob> claimed;
            try (OpContext ctx = OpContext.withDeadline(settings.callTimeout())) {
                claimed = attempts.claim(ctx, queue.name(), workerId, free, settings.leaseTtl());
            } catch (RuntimeException e) {
                permits.release(free);
                log.warn("Claim on queue '{}' failed; backing off {}", queue.name(), settings.pollIntervalMax(), e);
                sleep(settings.pollIntervalMax());
                continue;
            }
            permits.release(free - claimed.size());
            metrics.claimed(queue.name(), claimed.size());
            long claimedAt = System.nanoTime();
            for (LeasedJob job : claimed) {
                dispatch(job, claimedAt);
            }
            if (claimed.isEmpty()) {
                sleep(idle);
                idle = min(idle.multipliedBy(2), settings.pollIntervalMax());
            } else {
                idle = settings.pollIntervalMin();
            }
        }
    }

    private void dispatch(LeasedJob job, long claimedAt) {
        activeJobs.incrementAndGet();
        try {
            Thread.ofVirtual().name("job-" + job.lease().jobId()).start(() -> {
                try {
                    executor.run(job, queue.jobTimeout(), claimedAt);
                } finally {
                    permits.release();
                    activeJobs.decrementAndGet();
                }
            });
        } catch (RuntimeException e) {
            permits.release();
            activeJobs.decrementAndGet();
            log.error("Could not start job {}; its lease will expire and the reaper will retry it", job.lease().jobId(), e);
        }
    }

    private int acquireFreePermits() {
        try {
            if (!permits.tryAcquire(PERMIT_WAIT_MS, TimeUnit.MILLISECONDS)) {
                return 0;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        }
        return 1 + permits.drainPermits();
    }

    private void sleep(Duration duration) {
        try {
            stopSignal.await(duration.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean stopped() {
        return stopSignal.getCount() == 0 || Thread.currentThread().isInterrupted();
    }

    private static Duration min(Duration a, Duration b) {
        return a.compareTo(b) <= 0 ? a : b;
    }
}
