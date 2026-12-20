package com.example.scheduler.worker;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.domain.Lease;
import com.example.scheduler.execution.domain.RenewResult;
import com.example.scheduler.observability.SchedulerMetrics;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Renews every lease this worker holds in one statement, and self-fences jobs whose lease has not
 * been renewed recently enough. Runs on its own platform thread so busy job threads cannot starve it.
 */
final class HeartbeatService {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatService.class);

    private final AttemptService attempts;
    private final Map<UUID, RunningJob> inFlight;
    private final Duration leaseTtl;
    private final Duration callTimeout;
    private final long selfFenceAfterNanos;
    private final SchedulerMetrics metrics;

    HeartbeatService(AttemptService attempts, Map<UUID, RunningJob> inFlight, Duration leaseTtl,
                     Duration callTimeout, Duration selfFenceAfter, SchedulerMetrics metrics) {
        this.attempts = attempts;
        this.inFlight = inFlight;
        this.leaseTtl = leaseTtl;
        this.callTimeout = callTimeout;
        this.selfFenceAfterNanos = selfFenceAfter.toNanos();
        this.metrics = metrics;
    }

    void tick() {
        List<RunningJob> held = inFlight.values().stream().filter(r -> !r.isFinishing()).toList();
        if (held.isEmpty()) {
            return;
        }
        renew(held);
        selfFence(held);
    }

    private void renew(List<RunningJob> held) {
        List<Lease> leases = held.stream().map(r -> r.job().lease()).toList();
        long sentAt = System.nanoTime(); // the new expiry is computed after this instant, so it is a safe lower bound
        try (OpContext ctx = OpContext.withDeadline(callTimeout)) {
            RenewResult result = attempts.renew(ctx, leases, leaseTtl);
            for (RunningJob running : held) {
                UUID id = running.job().lease().jobId();
                if (result.renewed().contains(id)) {
                    running.renewedAt(sentAt);
                    if (result.cancelRequested().contains(id) && running.stop(RunningJob.State.CANCELLED)) {
                        log.info("Cancel requested for job {}; stopping the handler", id);
                    }
                } else if (result.lost().contains(id) && running.stop(RunningJob.State.LEASE_LOST)) {
                    metrics.leaseLost(running.job().queue(), "renew_rejected");
                    log.warn("Lease for job {} was lost (reaped or re-claimed); cancelling the handler", id);
                }
            }
        } catch (RuntimeException e) {
            log.warn("Heartbeat for {} leases failed; will retry next tick", leases.size(), e);
        }
    }

    private void selfFence(List<RunningJob> held) {
        long now = System.nanoTime();
        for (RunningJob running : held) {
            if (now - running.lastRenewedNanos() > selfFenceAfterNanos && running.stop(RunningJob.State.LEASE_LOST)) {
                metrics.leaseLost(running.job().queue(), "self_fenced");
                log.warn("Job {} self-fenced: lease not renewed for over {} ms",
                        running.job().lease().jobId(), Duration.ofNanos(selfFenceAfterNanos).toMillis());
            }
        }
    }
}
