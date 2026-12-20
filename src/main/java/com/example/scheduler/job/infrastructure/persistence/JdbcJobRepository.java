package com.example.scheduler.job.infrastructure.persistence;

import static com.example.scheduler.shared.jdbc.Rows.instant;
import static com.example.scheduler.shared.jdbc.Rows.timestamp;

import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.domain.CancelOutcome;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.IdempotencyConflictException;
import com.example.scheduler.job.domain.Job;
import com.example.scheduler.job.domain.JobState;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.QueueDepth;
import com.example.scheduler.job.domain.ReplayOutcome;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.shared.Ids;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.shared.jdbc.JsonMaps;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public final class JdbcJobRepository implements JobRepository {

    // ON CONFLICT DO NOTHING waits for a concurrent insert of the same key to commit or roll back,
    // so the follow-up SELECT always sees the winner.
    private static final String INSERT = """
            INSERT INTO jobs (id, queue, job_type, priority, payload, idempotency_key, state, run_at, max_attempts,
                              trace_context)
            VALUES (?, ?, ?, ?, ?::jsonb, ?, 'PENDING', COALESCE(?, now()), ?, ?::jsonb)
            ON CONFLICT (queue, idempotency_key) DO NOTHING
            RETURNING id
            """;

    // jsonb equality ignores key order and whitespace, so a client retry with re-serialized JSON still matches.
    private static final String FIND_BY_KEY = """
            SELECT id, payload = ?::jsonb AS same_payload
              FROM jobs
             WHERE queue = ? AND idempotency_key = ?
            """;

    private static final String FIND_BY_ID = """
            SELECT id, queue, job_type, priority, payload::text AS payload, idempotency_key, state, run_at,
                   attempts, max_attempts, lease_owner, lease_token, lease_expires_at, last_outcome,
                   last_error_type, last_error_message, dead_reason, dead_at, created_at, updated_at
              FROM jobs
             WHERE id = ?
            """;

    // Terminal COMPLETED/CANCELLED rows are excluded: they are the bulk of the table and not a backlog.
    private static final String QUEUE_DEPTHS = """
            SELECT queue, state, count(*) AS jobs
              FROM jobs
             WHERE state IN ('PENDING', 'RETRYING', 'RUNNING', 'DEAD_LETTER')
             GROUP BY queue, state
            """;

    // One statement: lock the row, then either cancel it (queued) or flag it (running).
    private static final String CANCEL = """
            WITH target AS (SELECT id, state FROM jobs WHERE id = ? FOR UPDATE),
            queued AS (
                UPDATE jobs j SET state = 'CANCELLED', last_outcome = 'CANCELLED', updated_at = now()
                  FROM target t WHERE j.id = t.id AND t.state IN ('PENDING', 'RETRYING')
                RETURNING j.id
            ),
            running AS (
                UPDATE jobs j SET cancel_requested = true, updated_at = now()
                  FROM target t WHERE j.id = t.id AND t.state = 'RUNNING'
                RETURNING j.id
            )
            SELECT t.state, (SELECT count(*) FROM queued) AS cancelled, (SELECT count(*) FROM running) AS flagged
              FROM target t
            """;

    private static final String REPLAY = """
            WITH upd AS (
                UPDATE jobs
                   SET state = 'PENDING', attempts = 0, run_at = now(), redrive_count = redrive_count + 1,
                       last_redriven_at = now(), dead_reason = NULL, dead_at = NULL, cancel_requested = false,
                       updated_at = now()
                 WHERE id = ? AND state = 'DEAD_LETTER'
                RETURNING id
            ),
            entry AS (
                UPDATE dead_letter_entries d SET redriven_at = now()
                 WHERE d.id = (SELECT max(id) FROM dead_letter_entries WHERE job_id = ?)
                   AND EXISTS (SELECT 1 FROM upd)
                RETURNING d.id
            )
            SELECT (SELECT count(*) FROM upd) AS replayed, EXISTS (SELECT 1 FROM jobs WHERE id = ?) AS found
            """;

    // jobs_finished_idx (V3) serves this scan; SKIP LOCKED lets several instances run it at once.
    private static final String DELETE_FINISHED = """
            DELETE FROM jobs
             WHERE id IN (SELECT id FROM jobs
                           WHERE state IN ('COMPLETED', 'CANCELLED')
                             AND updated_at < now() - ? * interval '1 millisecond'
                           ORDER BY updated_at
                           LIMIT ?
                           FOR UPDATE SKIP LOCKED)
            """;

    private final Jdbc jdbc;
    private final int defaultMaxAttempts;

    public JdbcJobRepository(Jdbc jdbc, int defaultMaxAttempts) {
        this.jdbc = jdbc;
        this.defaultMaxAttempts = defaultMaxAttempts;
    }

    @Override
    public SubmitResult submit(OpContext ctx, NewJob job) {
        UUID id = Ids.uuidV7();
        return jdbc.withConnection(ctx, c -> {
            List<UUID> inserted = jdbc.query(ctx, c, INSERT, ps -> {
                ps.setObject(1, id);
                ps.setString(2, job.queue());
                ps.setString(3, job.jobType());
                ps.setShort(4, (short) job.priority());
                ps.setString(5, job.payloadJson());
                ps.setString(6, job.idempotencyKey());
                ps.setTimestamp(7, timestamp(job.runAt()));
                ps.setInt(8, job.maxAttempts() != null ? job.maxAttempts() : defaultMaxAttempts);
                ps.setString(9, JsonMaps.toJson(job.traceContext()));
            }, rs -> rs.getObject("id", UUID.class));
            if (!inserted.isEmpty()) {
                return new SubmitResult(inserted.getFirst(), true);
            }
            var existing = jdbc.query(ctx, c, FIND_BY_KEY, ps -> {
                ps.setString(1, job.payloadJson());
                ps.setString(2, job.queue());
                ps.setString(3, job.idempotencyKey());
            }, rs -> new Existing(rs.getObject("id", UUID.class), rs.getBoolean("same_payload")));
            if (existing.isEmpty()) {
                // Only possible if the row was deleted between the two statements.
                throw new IllegalStateException("job with key '%s' vanished during submit".formatted(job.idempotencyKey()));
            }
            Existing found = existing.getFirst();
            if (!found.samePayload()) {
                throw new IdempotencyConflictException(job.queue(), job.idempotencyKey(), found.id());
            }
            return new SubmitResult(found.id(), false);
        });
    }

    @Override
    public Optional<Job> findById(OpContext ctx, UUID id) {
        return jdbc.query(ctx, FIND_BY_ID, ps -> ps.setObject(1, id), JdbcJobRepository::mapJob)
                .stream().findFirst();
    }

    @Override
    public List<QueueDepth> queueDepths(OpContext ctx) {
        return jdbc.query(ctx, QUEUE_DEPTHS, ps -> { }, rs -> new QueueDepth(
                rs.getString("queue"), JobState.valueOf(rs.getString("state")), rs.getLong("jobs")));
    }

    @Override
    public CancelOutcome cancel(OpContext ctx, UUID id) {
        var rows = jdbc.query(ctx, CANCEL, ps -> ps.setObject(1, id),
                rs -> rs.getLong("cancelled") > 0 ? CancelOutcome.CANCELLED
                        : rs.getLong("flagged") > 0 ? CancelOutcome.CANCEL_REQUESTED
                        : CancelOutcome.NOT_CANCELLABLE);
        return rows.isEmpty() ? CancelOutcome.NOT_FOUND : rows.getFirst();
    }

    @Override
    public ReplayOutcome replay(OpContext ctx, UUID id) {
        return jdbc.query(ctx, REPLAY, ps -> {
            ps.setObject(1, id);
            ps.setObject(2, id);
            ps.setObject(3, id);
        }, rs -> rs.getLong("replayed") > 0 ? ReplayOutcome.REPLAYED
                : rs.getBoolean("found") ? ReplayOutcome.NOT_DEAD_LETTERED
                : ReplayOutcome.NOT_FOUND).getFirst();
    }

    @Override
    public int deleteFinishedOlderThan(OpContext ctx, Duration age, int limit) {
        return jdbc.withConnection(ctx, c -> jdbc.update(ctx, c, DELETE_FINISHED, ps -> {
            ps.setLong(1, age.toMillis());
            ps.setInt(2, limit);
        }));
    }

    private static Job mapJob(ResultSet rs) throws SQLException {
        String deadReason = rs.getString("dead_reason");
        return new Job(
                rs.getObject("id", UUID.class),
                rs.getString("queue"),
                rs.getString("job_type"),
                rs.getShort("priority"),
                rs.getString("payload"),
                rs.getString("idempotency_key"),
                JobState.valueOf(rs.getString("state")),
                instant(rs, "run_at"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                rs.getString("lease_owner"),
                rs.getLong("lease_token"),
                instant(rs, "lease_expires_at"),
                rs.getString("last_outcome"),
                rs.getString("last_error_type"),
                rs.getString("last_error_message"),
                deadReason == null ? null : DeadReason.valueOf(deadReason),
                instant(rs, "dead_at"),
                instant(rs, "created_at"),
                instant(rs, "updated_at"));
    }

    private record Existing(UUID id, boolean samePayload) {
    }
}
