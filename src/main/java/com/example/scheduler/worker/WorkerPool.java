package com.example.scheduler.worker;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.observability.JobTracing;
import com.example.scheduler.observability.SchedulerMetrics;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Bounded worker pool: one poller per queue, jobs on virtual threads limited per queue, one
 * heartbeat thread for all leases. Stopping (SIGTERM/SIGINT through Spring's shutdown hook) stops
 * claiming, drains, then releases what is left (ADR-003).
 */
public final class WorkerPool implements SmartLifecycle {

    /** Stops before the web server and data source, so jobs can still record their outcome. */
    public static final int PHASE = Integer.MAX_VALUE - 1000;

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);
    private static final long IDLE_POLL_MS = 20;

    private final AttemptService attempts;
    private final WorkerProperties settings;
    private final String workerId;
    private final Map<UUID, RunningJob> inFlight = new ConcurrentHashMap<>();
    private final AtomicInteger activeJobs = new AtomicInteger();
    private final AtomicBoolean cancelAll = new AtomicBoolean();
    private final AtomicBoolean running = new AtomicBoolean();
    private final JobExecutor executor;
    private final HeartbeatService heartbeat;
    private final SchedulerMetrics metrics;
    private final List<Thread> pollers = new ArrayList<>();
    private CountDownLatch stopSignal;
    private ScheduledExecutorService heartbeatThread;

    public WorkerPool(AttemptService attempts, HandlerRegistry handlers, WorkerProperties settings, String workerId) {
        this(attempts, handlers, settings, workerId, SchedulerMetrics.noop(), JobTracing.noop());
    }

    public WorkerPool(AttemptService attempts, HandlerRegistry handlers, WorkerProperties settings, String workerId,
                      SchedulerMetrics metrics, JobTracing tracing) {
        this.attempts = attempts;
        this.settings = settings;
        this.workerId = workerId;
        this.metrics = metrics;
        this.executor = new JobExecutor(attempts, handlers, inFlight, cancelAll::get,
                settings.callTimeout(), settings.releaseCap(), metrics, tracing);
        this.heartbeat = new HeartbeatService(attempts, inFlight, settings.leaseTtl(),
                settings.heartbeatInterval(), settings.selfFenceAfter(), metrics);
        metrics.activeJobsGauge(activeJobs::get);
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        cancelAll.set(false);
        stopSignal = new CountDownLatch(1);
        heartbeatThread = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("worker-heartbeat").factory());
        long interval = settings.heartbeatInterval().toMillis();
        heartbeatThread.scheduleWithFixedDelay(this::safeHeartbeat, interval, interval, TimeUnit.MILLISECONDS);
        pollers.clear();
        for (WorkerProperties.Queue queue : settings.queues()) {
            var runner = new QueueRunner(queue, settings, attempts, executor, workerId, stopSignal, activeJobs, metrics);
            pollers.add(Thread.ofVirtual().name("poller-" + queue.name()).start(runner));
        }
        log.info("Worker pool started: worker={}, queues={}", workerId,
                settings.queues().stream().map(q -> q.name() + "x" + q.concurrency()).toList());
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        long started = System.nanoTime();
        log.info("Worker pool stopping: no new claims, {} jobs in flight, drain timeout {}",
                activeJobs.get(), settings.drainTimeout());
        stopSignal.countDown();
        joinPollers();

        int cancelled = 0;
        if (!awaitIdle(settings.drainTimeout())) {
            cancelAll.set(true);
            for (RunningJob job : inFlight.values()) {
                if (job.stop(RunningJob.State.SHUTDOWN)) {
                    cancelled++;
                }
            }
            log.info("Worker pool drain timeout reached: cancelled {} jobs, waiting up to {} for them to stop",
                    cancelled, settings.cancelGrace());
            awaitIdle(settings.cancelGrace());
        }

        heartbeatThread.shutdown();
        int abandoned = activeJobs.get();
        if (abandoned > 0) {
            log.warn("{} jobs ignored cancellation; their leases are kept and will expire for the reaper to retry",
                    abandoned);
        }
        log.info("Worker pool stopped in {} ms: cancelled={}, released={}, dead-lettered at release cap={}, abandoned={}",
                Duration.ofNanos(System.nanoTime() - started).toMillis(), cancelled,
                executor.releasedCount(), executor.deadLetteredAtCapCount(), abandoned);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    public int activeJobs() {
        return activeJobs.get();
    }

    public String workerId() {
        return workerId;
    }

    private void safeHeartbeat() {
        try {
            heartbeat.tick();
        } catch (RuntimeException e) {
            log.error("Heartbeat tick failed", e);
        }
    }

    private void joinPollers() {
        long deadline = System.nanoTime() + settings.callTimeout().plusSeconds(1).toNanos();
        for (Thread poller : pollers) {
            try {
                long left = deadline - System.nanoTime();
                if (left > 0) {
                    poller.join(Duration.ofNanos(left));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private boolean awaitIdle(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (activeJobs.get() > 0) {
            if (System.nanoTime() >= deadline) {
                return false;
            }
            try {
                Thread.sleep(IDLE_POLL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return activeJobs.get() == 0;
            }
        }
        return true;
    }
}
