package com.example.scheduler.job.application;

import com.example.scheduler.job.domain.CancelOutcome;
import com.example.scheduler.job.domain.IdempotencyConflictException;
import com.example.scheduler.job.domain.Job;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.QueueDepth;
import com.example.scheduler.job.domain.ReplayOutcome;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.shared.OpContext;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobRepository {

    /**
     * Inserts the job, or returns the existing one with the same {@code (queue, idempotencyKey)}.
     *
     * @throws IdempotencyConflictException the key exists with a different payload
     */
    SubmitResult submit(OpContext ctx, NewJob job);

    Optional<Job> findById(OpContext ctx, UUID id);

    /** Job counts per queue for the non-terminal states and DEAD_LETTER. */
    List<QueueDepth> queueDepths(OpContext ctx);

    CancelOutcome cancel(OpContext ctx, UUID id);

    /** DEAD_LETTER → PENDING: attempts reset, {@code redrive_count + 1}, latest dead-letter entry marked redriven. */
    ReplayOutcome replay(OpContext ctx, UUID id);

    /** Deletes up to {@code limit} COMPLETED/CANCELLED jobs last updated more than {@code age} ago. Attempts cascade. */
    int deleteFinishedOlderThan(OpContext ctx, Duration age, int limit);
}
