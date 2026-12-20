package com.example.scheduler.execution.application;

import com.example.scheduler.execution.domain.AttemptOutcome;
import com.example.scheduler.execution.domain.ErrorInfo;
import com.example.scheduler.execution.domain.Lease;
import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.execution.domain.ReapResult;
import com.example.scheduler.execution.domain.ReleaseOutcome;
import com.example.scheduler.execution.domain.RenewResult;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.Collection;
import java.util.List;

/**
 * Lease lifecycle. Every method after {@link #claim} is fenced: it changes the row only while it
 * is still {@code RUNNING} with the caller's token, and returns false (or reports the lease lost)
 * otherwise. A false result means another worker or the reaper owns the job now; the caller must
 * drop its result.
 */
public interface LeaseRepository {

    /** Claims up to {@code limit} due jobs. Never blocks on rows another worker is claiming. */
    List<LeasedJob> claim(OpContext ctx, String queue, String owner, int limit, Duration ttl);

    /** Extends many leases in one statement. */
    RenewResult renew(OpContext ctx, Collection<Lease> leases, Duration ttl);

    boolean complete(OpContext ctx, Lease lease);

    /** RUNNING → CANCELLED after a cancel request, with a CANCELLED attempt row. */
    boolean cancel(OpContext ctx, Lease lease);

    boolean retry(OpContext ctx, Lease lease, Duration delay, AttemptOutcome outcome, ErrorInfo error);

    boolean deadLetter(OpContext ctx, Lease lease, DeadReason reason, AttemptOutcome outcome, ErrorInfo error);

    /**
     * Hands an unfinished job back at shutdown: PENDING again with the attempt refunded. A job
     * released more than {@code releaseCap} times goes to DEAD_LETTER instead (ADR-003).
     */
    ReleaseOutcome release(OpContext ctx, Lease lease, int releaseCap);

    /** Moves up to {@code batchSize} expired leases to RETRYING or DEAD_LETTER in one transaction. */
    ReapResult reapExpired(OpContext ctx, int batchSize, ExpiredLeaseDecider decider);
}
