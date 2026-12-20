package com.example.scheduler.execution.infrastructure.persistence;

import static com.example.scheduler.shared.jdbc.Rows.instant;

import com.example.scheduler.execution.application.ExpiredLeaseDecider;
import com.example.scheduler.execution.application.LeaseRepository;
import com.example.scheduler.execution.domain.AttemptOutcome;
import com.example.scheduler.execution.domain.ErrorInfo;
import com.example.scheduler.execution.domain.FailureDecision;
import com.example.scheduler.execution.domain.Lease;
import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.execution.domain.ReapResult;
import com.example.scheduler.execution.domain.ReleaseOutcome;
import com.example.scheduler.execution.domain.RenewResult;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.shared.jdbc.JsonMaps;
import java.sql.Array;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Plain-SQL lease storage (ADR-001). All times come from the database clock. Each write after the
 * claim is one statement that updates the job and inserts its history rows together, so a fenced
 * miss writes nothing at all.
 */
public final class JdbcLeaseRepository implements LeaseRepository {

    // SKIP LOCKED: rows another transaction is claiming right now are skipped, not waited on, and
    // never returned twice. The row lock ends with this statement; the lease is the column values.
    private static final String CLAIM = """
            WITH picked AS (
                SELECT id
                  FROM jobs
                 WHERE queue = ? AND state IN ('PENDING', 'RETRYING') AND run_at <= now()
                 ORDER BY priority DESC, run_at
                 LIMIT ?
                 FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs j
               SET state = 'RUNNING',
                   lease_owner = ?,
                   lease_token = j.lease_token + 1,
                   attempts = j.attempts + 1,
                   lease_acquired_at = now(),
                   lease_expires_at = now() + ? * interval '1 millisecond',
                   updated_at = now()
              FROM picked
             WHERE j.id = picked.id
            RETURNING j.id, j.queue, j.job_type, j.priority, j.payload::text AS payload, j.attempts,
                      j.max_attempts, j.lease_token, j.lease_owner, j.lease_acquired_at, j.lease_expires_at,
                      j.trace_context::text AS trace_context
            """;

    private static final String RENEW = """
            UPDATE jobs
               SET lease_expires_at = now() + ? * interval '1 millisecond', updated_at = now()
             WHERE state = 'RUNNING'
               AND (id, lease_token) IN (SELECT * FROM unnest(?::uuid[], ?::bigint[]))
            RETURNING id, cancel_requested
            """;

    // p holds the parameters once, so the job update and the history insert cannot disagree.
    private static final String COMPLETE = """
            WITH p AS (SELECT ?::uuid AS job_id, ?::bigint AS token, ?::text AS worker),
            done AS (
                UPDATE jobs j
                   SET state = 'COMPLETED', completed_at = now(), lease_owner = NULL,
                       lease_expires_at = NULL, last_outcome = 'COMPLETED', updated_at = now()
                  FROM p
                 WHERE j.id = p.job_id AND j.lease_token = p.token AND j.state = 'RUNNING'
                RETURNING j.id, j.attempts, j.lease_token, j.lease_acquired_at, p.worker
            )
            INSERT INTO job_attempts (job_id, attempt_no, lease_token, worker_id, started_at, outcome)
            SELECT id, attempts, lease_token, worker, lease_acquired_at, 'COMPLETED' FROM done
            RETURNING job_id
            """;

    private static final String RETRY = """
            WITH p AS (SELECT ?::uuid AS job_id, ?::bigint AS token, ?::text AS worker, ?::bigint AS delay_ms,
                              ?::text AS outcome, ?::text AS error_type, ?::text AS error_message,
                              ?::text AS error_detail),
            upd AS (
                UPDATE jobs j
                   -- A cancel requested while it ran wins over the retry.
                   SET state = CASE WHEN j.cancel_requested THEN 'CANCELLED' ELSE 'RETRYING' END,
                       run_at = now() + p.delay_ms * interval '1 millisecond',
                       lease_owner = NULL, lease_expires_at = NULL, last_outcome = p.outcome,
                       last_error_type = p.error_type, last_error_message = p.error_message,
                       updated_at = now()
                  FROM p
                 WHERE j.id = p.job_id AND j.lease_token = p.token AND j.state = 'RUNNING'
                RETURNING j.id, j.attempts, j.lease_token, j.lease_acquired_at, p.*
            )
            INSERT INTO job_attempts (job_id, attempt_no, lease_token, worker_id, started_at, outcome,
                                      error_type, error_message, error_detail)
            SELECT id, attempts, lease_token, worker, lease_acquired_at, outcome,
                   error_type, error_message, error_detail
              FROM upd
            RETURNING job_id
            """;

    private static final String DEAD_LETTER = """
            WITH p AS (SELECT ?::uuid AS job_id, ?::bigint AS token, ?::text AS worker, ?::text AS reason,
                              ?::text AS outcome, ?::text AS error_type, ?::text AS error_message,
                              ?::text AS error_detail),
            upd AS (
                UPDATE jobs j
                   SET state = 'DEAD_LETTER', dead_reason = p.reason, dead_at = now(),
                       lease_owner = NULL, lease_expires_at = NULL, last_outcome = p.outcome,
                       last_error_type = p.error_type, last_error_message = p.error_message,
                       updated_at = now()
                  FROM p
                 WHERE j.id = p.job_id AND j.lease_token = p.token AND j.state = 'RUNNING'
                RETURNING j.id, j.queue, j.attempts, j.lease_token, j.lease_acquired_at, p.*
            ),
            attempt AS (
                INSERT INTO job_attempts (job_id, attempt_no, lease_token, worker_id, started_at, outcome,
                                          error_type, error_message, error_detail)
                SELECT id, attempts, lease_token, worker, lease_acquired_at, outcome,
                       error_type, error_message, error_detail
                  FROM upd
            )
            INSERT INTO dead_letter_entries (job_id, queue, reason, attempts, lease_token, error_type, error_message)
            SELECT id, queue, reason, attempts, lease_token, error_type, error_message FROM upd
            RETURNING job_id
            """;

    // Shutdown is not the job's fault, so the attempt is refunded (attempts - 1).
    private static final String RELEASE = """
            WITH p AS (SELECT ?::uuid AS job_id, ?::bigint AS token, ?::text AS worker),
            upd AS (
                UPDATE jobs j
                   SET state = CASE WHEN j.cancel_requested THEN 'CANCELLED' ELSE 'PENDING' END,
                       run_at = now(), attempts = j.attempts - 1,
                       release_count = j.release_count + 1, lease_owner = NULL, lease_expires_at = NULL,
                       last_outcome = 'RELEASED', updated_at = now()
                  FROM p
                 WHERE j.id = p.job_id AND j.lease_token = p.token AND j.state = 'RUNNING'
                RETURNING j.id, j.attempts + 1 AS attempt_no, j.lease_token, j.lease_acquired_at, p.worker
            )
            INSERT INTO job_attempts (job_id, attempt_no, lease_token, worker_id, started_at, outcome)
            SELECT id, attempt_no, lease_token, worker, lease_acquired_at, 'RELEASED' FROM upd
            RETURNING job_id
            """;

    private static final String LOCK_FOR_RELEASE = """
            SELECT release_count
              FROM jobs
             WHERE id = ? AND lease_token = ? AND state = 'RUNNING'
               FOR UPDATE
            """;

    private static final String CANCEL_RUNNING = """
            WITH p AS (SELECT ?::uuid AS job_id, ?::bigint AS token, ?::text AS worker),
            upd AS (
                UPDATE jobs j
                   SET state = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL,
                       last_outcome = 'CANCELLED', updated_at = now()
                  FROM p
                 WHERE j.id = p.job_id AND j.lease_token = p.token AND j.state = 'RUNNING'
                RETURNING j.id, j.attempts, j.lease_token, j.lease_acquired_at, p.worker
            )
            INSERT INTO job_attempts (job_id, attempt_no, lease_token, worker_id, started_at, outcome)
            SELECT id, attempts, lease_token, worker, lease_acquired_at, 'CANCELLED' FROM upd
            RETURNING job_id
            """;

    // Locks the expired rows for the rest of the reaper transaction. A late heartbeat waits on the
    // lock and then finds the row no longer RUNNING with its token.
    private static final String SELECT_EXPIRED = """
            SELECT id, attempts, max_attempts, lease_token, lease_owner, lease_expires_at
              FROM jobs
             WHERE state = 'RUNNING' AND lease_expires_at < now()
             ORDER BY lease_expires_at
             LIMIT ?
             FOR UPDATE SKIP LOCKED
            """;

    private final Jdbc jdbc;

    public JdbcLeaseRepository(Jdbc jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<LeasedJob> claim(OpContext ctx, String queue, String owner, int limit, Duration ttl) {
        if (limit < 1) {
            return List.of();
        }
        return jdbc.query(ctx, CLAIM, ps -> {
            ps.setString(1, queue);
            ps.setInt(2, limit);
            ps.setString(3, owner);
            ps.setLong(4, positiveMillis(ttl));
        }, rs -> new LeasedJob(
                new Lease(rs.getObject("id", UUID.class), rs.getLong("lease_token"),
                        rs.getString("lease_owner"), instant(rs, "lease_expires_at")),
                rs.getString("queue"),
                rs.getString("job_type"),
                rs.getShort("priority"),
                rs.getString("payload"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                instant(rs, "lease_acquired_at"),
                JsonMaps.fromJson(rs.getString("trace_context"))));
    }

    @Override
    public RenewResult renew(OpContext ctx, Collection<Lease> leases, Duration ttl) {
        if (leases.isEmpty()) {
            return new RenewResult(Set.of(), Set.of(), Set.of());
        }
        Set<UUID> renewed = new HashSet<>();
        Set<UUID> cancelRequested = new HashSet<>();
        jdbc.withConnection(ctx, c -> {
            Array ids = c.createArrayOf("uuid", leases.stream().map(Lease::jobId).toArray());
            Array tokens = c.createArrayOf("int8", leases.stream().map(Lease::token).toArray());
            return jdbc.query(ctx, c, RENEW, ps -> {
                ps.setLong(1, positiveMillis(ttl));
                ps.setArray(2, ids);
                ps.setArray(3, tokens);
            }, rs -> {
                UUID id = rs.getObject("id", UUID.class);
                renewed.add(id);
                if (rs.getBoolean("cancel_requested")) {
                    cancelRequested.add(id);
                }
                return id;
            });
        });
        Set<UUID> lost = new HashSet<>();
        for (Lease lease : leases) {
            if (!renewed.contains(lease.jobId())) {
                lost.add(lease.jobId());
            }
        }
        return new RenewResult(renewed, lost, cancelRequested);
    }

    @Override
    public boolean complete(OpContext ctx, Lease lease) {
        return jdbc.withConnection(ctx, c -> jdbc.query(ctx, c, COMPLETE, ps -> {
            ps.setObject(1, lease.jobId());
            ps.setLong(2, lease.token());
            ps.setString(3, lease.owner());
        }, rs -> rs.getObject(1)).size() == 1);
    }

    @Override
    public boolean retry(OpContext ctx, Lease lease, Duration delay, AttemptOutcome outcome, ErrorInfo error) {
        return jdbc.withConnection(ctx, c -> retry(ctx, c, lease, delay, outcome, error));
    }

    @Override
    public boolean deadLetter(OpContext ctx, Lease lease, DeadReason reason, AttemptOutcome outcome, ErrorInfo error) {
        return jdbc.withConnection(ctx, c -> deadLetter(ctx, c, lease, reason, outcome, error));
    }

    @Override
    public boolean cancel(OpContext ctx, Lease lease) {
        return jdbc.withConnection(ctx, c -> jdbc.query(ctx, c, CANCEL_RUNNING, ps -> {
            ps.setObject(1, lease.jobId());
            ps.setLong(2, lease.token());
            ps.setString(3, lease.owner());
        }, rs -> rs.getObject(1)).size() == 1);
    }

    @Override
    public ReleaseOutcome release(OpContext ctx, Lease lease, int releaseCap) {
        return jdbc.inTransaction(ctx, c -> {
            List<Integer> releaseCount = jdbc.query(ctx, c, LOCK_FOR_RELEASE, ps -> {
                ps.setObject(1, lease.jobId());
                ps.setLong(2, lease.token());
            }, rs -> rs.getInt("release_count"));
            if (releaseCount.isEmpty()) {
                return ReleaseOutcome.LOST;
            }
            if (releaseCount.getFirst() >= releaseCap) {
                ErrorInfo error = ErrorInfo.of("ReleaseCap",
                        "released at shutdown %d times (cap %d)".formatted(releaseCount.getFirst(), releaseCap));
                deadLetter(ctx, c, lease, DeadReason.RELEASE_CAP, AttemptOutcome.RELEASED, error);
                return ReleaseOutcome.DEAD_LETTERED;
            }
            jdbc.query(ctx, c, RELEASE, ps -> {
                ps.setObject(1, lease.jobId());
                ps.setLong(2, lease.token());
                ps.setString(3, lease.owner());
            }, rs -> rs.getObject(1));
            return ReleaseOutcome.RELEASED;
        });
    }

    @Override
    public ReapResult reapExpired(OpContext ctx, int batchSize, ExpiredLeaseDecider decider) {
        return jdbc.inTransaction(ctx, c -> {
            List<Expired> expired = jdbc.query(ctx, c, SELECT_EXPIRED, ps -> ps.setInt(1, batchSize),
                    rs -> new Expired(
                            new Lease(rs.getObject("id", UUID.class), rs.getLong("lease_token"),
                                    rs.getString("lease_owner"), instant(rs, "lease_expires_at")),
                            rs.getInt("attempts"),
                            rs.getInt("max_attempts")));
            int retried = 0;
            int deadLettered = 0;
            for (Expired job : expired) {
                ErrorInfo error = ErrorInfo.of("LeaseExpired",
                        "lease of worker %s expired at %s".formatted(job.lease().owner(), job.lease().expiresAt()));
                switch (decider.decide(job.attempts(), job.maxAttempts())) {
                    case FailureDecision.Retry r -> {
                        retry(ctx, c, job.lease(), r.delay(), AttemptOutcome.LEASE_EXPIRED, error);
                        retried++;
                    }
                    case FailureDecision.DeadLetter d -> {
                        deadLetter(ctx, c, job.lease(), d.reason(), AttemptOutcome.LEASE_EXPIRED, error);
                        deadLettered++;
                    }
                }
            }
            return new ReapResult(retried, deadLettered);
        });
    }

    private boolean retry(OpContext ctx, Connection c, Lease lease, Duration delay, AttemptOutcome outcome,
                          ErrorInfo error) throws SQLException {
        return jdbc.query(ctx, c, RETRY, ps -> {
            ps.setObject(1, lease.jobId());
            ps.setLong(2, lease.token());
            ps.setString(3, lease.owner());
            ps.setLong(4, Math.max(0, delay.toMillis()));
            ps.setString(5, outcome.name());
            ps.setString(6, error.type());
            ps.setString(7, error.message());
            ps.setString(8, error.detail());
        }, rs -> rs.getObject(1)).size() == 1;
    }

    private boolean deadLetter(OpContext ctx, Connection c, Lease lease, DeadReason reason, AttemptOutcome outcome,
                               ErrorInfo error) throws SQLException {
        return jdbc.query(ctx, c, DEAD_LETTER, ps -> {
            ps.setObject(1, lease.jobId());
            ps.setLong(2, lease.token());
            ps.setString(3, lease.owner());
            ps.setString(4, reason.name());
            ps.setString(5, outcome.name());
            ps.setString(6, error.type());
            ps.setString(7, error.message());
            ps.setString(8, error.detail());
        }, rs -> rs.getObject(1)).size() == 1;
    }

    private static long positiveMillis(Duration ttl) {
        long millis = ttl.toMillis();
        if (millis <= 0) {
            throw new IllegalArgumentException("lease ttl must be positive");
        }
        return millis;
    }

    private record Expired(Lease lease, int attempts, int maxAttempts) {
    }
}
