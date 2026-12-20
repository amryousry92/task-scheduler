package com.example.scheduler.worker;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.execution.domain.ReleaseOutcome;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.handler.JobContext;
import com.example.scheduler.handler.JobHandler;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs one claimed job on the calling thread and records its outcome. */
final class JobExecutor {

    private static final Logger log = LoggerFactory.getLogger(JobExecutor.class);

    private final AttemptService attempts;
    private final HandlerRegistry handlers;
    private final Map<UUID, RunningJob> inFlight;
    private final BooleanSupplier cancelAll;
    private final Duration callTimeout;
    private final int releaseCap;
    private final AtomicInteger released = new AtomicInteger();
    private final AtomicInteger deadLetteredAtCap = new AtomicInteger();

    JobExecutor(AttemptService attempts, HandlerRegistry handlers, Map<UUID, RunningJob> inFlight,
                BooleanSupplier cancelAll, Duration callTimeout, int releaseCap) {
        this.attempts = attempts;
        this.handlers = handlers;
        this.inFlight = inFlight;
        this.cancelAll = cancelAll;
        this.callTimeout = callTimeout;
        this.releaseCap = releaseCap;
    }

    void run(LeasedJob job, Duration jobTimeout, long claimedAtNanos) {
        UUID id = job.lease().jobId();
        try (OpContext jobContext = OpContext.withDeadline(jobTimeout)) {
            var running = new RunningJob(job, Thread.currentThread(), jobContext, claimedAtNanos);
            inFlight.put(id, running);
            try {
                // Shutdown may have cancelled everything between the claim and this registration.
                if (cancelAll.getAsBoolean()) {
                    running.stop(RunningJob.State.SHUTDOWN);
                }
                Throwable failure = null;
                try {
                    JobHandler handler = handlers.find(job.jobType())
                            .orElseThrow(() -> new NoHandlerException(job.jobType()));
                    handler.handle(new JobContext(id, job.queue(), job.jobType(), job.payloadJson(),
                            job.attempts(), job.maxAttempts(), jobContext));
                } catch (Throwable t) {
                    failure = t;
                }
                finish(running, failure, jobTimeout);
                if (failure instanceof VirtualMachineError fatal) {
                    throw fatal;
                }
            } finally {
                inFlight.remove(id);
                Thread.interrupted();
            }
        }
    }

    int releasedCount() {
        return released.get();
    }

    int deadLetteredAtCapCount() {
        return deadLetteredAtCap.get();
    }

    private void finish(RunningJob running, Throwable failure, Duration jobTimeout) {
        RunningJob.State stopReason = running.beginFinishing();
        Thread.interrupted(); // a pending interrupt must not leak into the storage calls below
        LeasedJob job = running.job();
        UUID id = job.lease().jobId();
        // A fresh context: the job's own context is cancelled in most of these paths.
        try (OpContext call = OpContext.withDeadline(callTimeout)) {
            if (stopReason == RunningJob.State.LEASE_LOST) {
                log.warn("Lease lost for job {}; result dropped, the job belongs to another worker now", id);
                return;
            }
            if (failure == null) {
                if (!attempts.complete(call, job.lease())) {
                    log.warn("Job {} finished but its lease was gone; result dropped", id);
                }
                return;
            }
            switch (stopReason) {
                case null -> attempts.fail(call, job, failure);
                case TIMEOUT -> attempts.fail(call, job,
                        new JobTimeoutException(jobTimeout, failure.getClass().getName()));
                case SHUTDOWN -> recordRelease(call, job);
                case LEASE_LOST, FINISHING -> throw new IllegalStateException("unreachable: " + stopReason);
            }
        } catch (RuntimeException e) {
            log.error("Could not record the outcome of job {}; its lease will expire and the reaper will retry it", id, e);
        }
    }

    private void recordRelease(OpContext call, LeasedJob job) {
        ReleaseOutcome outcome = attempts.release(call, job.lease(), releaseCap);
        switch (outcome) {
            case RELEASED -> released.incrementAndGet();
            case DEAD_LETTERED -> deadLetteredAtCap.incrementAndGet();
            case LOST -> log.warn("Job {} could not be released; its lease was already gone", job.lease().jobId());
        }
    }
}
