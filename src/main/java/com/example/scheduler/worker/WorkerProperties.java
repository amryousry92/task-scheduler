package com.example.scheduler.worker;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Worker pool settings (ADR-003). Defaults live in {@code application.yml}.
 *
 * @param id               worker id written to leases; blank means hostname-pid-random
 * @param leaseTtl         how long a claim lasts without a heartbeat
 * @param heartbeatInterval how often all held leases are renewed in one statement
 * @param selfFenceMargin  a job whose lease was not renewed for {@code leaseTtl - selfFenceMargin} is
 *                         cancelled before the database could consider the lease expired
 * @param drainTimeout     on shutdown, how long in-flight jobs may keep running
 * @param cancelGrace      after the drain, how long cancelled jobs get to stop and release their lease
 * @param releaseCap       releases allowed per job before it is dead-lettered (RELEASE_CAP)
 * @param callTimeout      deadline for each claim / complete / fail / release call
 */
@ConfigurationProperties("scheduler.worker")
public record WorkerProperties(
        boolean enabled,
        String id,
        List<Queue> queues,
        Duration leaseTtl,
        Duration heartbeatInterval,
        Duration selfFenceMargin,
        Duration pollIntervalMin,
        Duration pollIntervalMax,
        Duration drainTimeout,
        Duration cancelGrace,
        int releaseCap,
        Duration callTimeout) {

    /** @param concurrency maximum jobs of this queue running at once on this worker */
    public record Queue(String name, int concurrency, Duration jobTimeout) {

        public Queue {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("queue name must not be blank");
            }
            if (concurrency < 1) {
                throw new IllegalArgumentException("queue '%s': concurrency must be >= 1".formatted(name));
            }
            positive(jobTimeout, "queue '%s' job-timeout".formatted(name));
        }
    }

    public WorkerProperties {
        queues = List.copyOf(Objects.requireNonNull(queues, "queues"));
        if (enabled && queues.isEmpty()) {
            throw new IllegalArgumentException("scheduler.worker.queues must not be empty");
        }
        var names = new HashSet<String>();
        for (Queue queue : queues) {
            if (!names.add(queue.name())) {
                throw new IllegalArgumentException("queue '%s' configured twice".formatted(queue.name()));
            }
        }
        positive(leaseTtl, "lease-ttl");
        positive(heartbeatInterval, "heartbeat-interval");
        positive(selfFenceMargin, "self-fence-margin");
        positive(pollIntervalMin, "poll-interval-min");
        positive(pollIntervalMax, "poll-interval-max");
        positive(drainTimeout, "drain-timeout");
        positive(cancelGrace, "cancel-grace");
        positive(callTimeout, "call-timeout");
        if (pollIntervalMax.compareTo(pollIntervalMin) < 0) {
            throw new IllegalArgumentException("poll-interval-max must be >= poll-interval-min");
        }
        if (heartbeatInterval.compareTo(selfFenceAfter(leaseTtl, selfFenceMargin)) >= 0) {
            throw new IllegalArgumentException(
                    "heartbeat-interval must be shorter than lease-ttl - self-fence-margin, or leases self-fence between heartbeats");
        }
        if (releaseCap < 0) {
            throw new IllegalArgumentException("release-cap must be >= 0");
        }
    }

    public Duration selfFenceAfter() {
        return selfFenceAfter(leaseTtl, selfFenceMargin);
    }

    /** Longest time {@code stop()} can block, not counting the pollers' last claim call. */
    public Duration shutdownBudget() {
        return drainTimeout.plus(cancelGrace).plus(callTimeout);
    }

    private static Duration selfFenceAfter(Duration ttl, Duration margin) {
        Duration after = ttl.minus(margin);
        if (after.isNegative() || after.isZero()) {
            throw new IllegalArgumentException("self-fence-margin must be shorter than lease-ttl");
        }
        return after;
    }

    private static void positive(Duration value, String name) {
        if (value == null || value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
    }
}
