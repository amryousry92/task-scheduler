package com.example.scheduler.execution.application;

import com.example.scheduler.execution.domain.AttemptOutcome;
import com.example.scheduler.execution.domain.ErrorInfo;
import com.example.scheduler.execution.domain.FailureDecision;
import com.example.scheduler.execution.domain.Lease;
import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.execution.domain.ReapResult;
import com.example.scheduler.execution.domain.ReleaseOutcome;
import com.example.scheduler.execution.domain.RenewResult;
import com.example.scheduler.handler.NonRetryableException;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.random.RandomGenerator;

/**
 * Applies the state machine to attempts. The only place that decides between RETRYING and
 * DEAD_LETTER, for handler failures and expired leases alike.
 */
public final class AttemptService {

    /** @param applied false when the lease was already lost, so nothing was written */
    public record FailureResult(FailureDecision decision, boolean applied) {
    }

    private final LeaseRepository leases;
    private final RetryPolicy retryPolicy;
    private final RandomGenerator random;

    /** @param random must be safe for concurrent use (for example {@link java.util.Random}) */
    public AttemptService(LeaseRepository leases, RetryPolicy retryPolicy, RandomGenerator random) {
        this.leases = leases;
        this.retryPolicy = retryPolicy;
        this.random = random;
    }

    public List<LeasedJob> claim(OpContext ctx, String queue, String owner, int limit, Duration ttl) {
        return leases.claim(ctx, queue, owner, limit, ttl);
    }

    public RenewResult renew(OpContext ctx, Collection<Lease> held, Duration ttl) {
        return leases.renew(ctx, held, ttl);
    }

    /** @return false when the lease was lost: the result must be discarded */
    public boolean complete(OpContext ctx, Lease lease) {
        return leases.complete(ctx, lease);
    }

    /** @return false when the lease was lost */
    public boolean cancel(OpContext ctx, Lease lease) {
        return leases.cancel(ctx, lease);
    }

    public FailureResult fail(OpContext ctx, LeasedJob job, Throwable error) {
        boolean retryable = !isNonRetryable(error);
        FailureDecision decision = FailureDecision.decide(job.attempts(), job.maxAttempts(), retryable, retryPolicy, random);
        ErrorInfo info = ErrorInfo.from(error);
        boolean applied = switch (decision) {
            case FailureDecision.Retry r ->
                    leases.retry(ctx, job.lease(), r.delay(), AttemptOutcome.FAILED_RETRYABLE, info);
            case FailureDecision.DeadLetter d ->
                    leases.deadLetter(ctx, job.lease(), d.reason(), outcomeFor(d.reason()), info);
        };
        return new FailureResult(decision, applied);
    }

    public ReleaseOutcome release(OpContext ctx, Lease lease, int releaseCap) {
        return leases.release(ctx, lease, releaseCap);
    }

    public ReapResult reapExpired(OpContext ctx, int batchSize) {
        // An expired lease counts as a retryable failure: the attempt was used, the cause is unknown.
        return leases.reapExpired(ctx, batchSize,
                (attempts, maxAttempts) -> FailureDecision.decide(attempts, maxAttempts, true, retryPolicy, random));
    }

    private static AttemptOutcome outcomeFor(DeadReason reason) {
        return reason == DeadReason.NON_RETRYABLE ? AttemptOutcome.FAILED_PERMANENT : AttemptOutcome.FAILED_RETRYABLE;
    }

    private static boolean isNonRetryable(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof NonRetryableException) {
                return true;
            }
        }
        return false;
    }
}
