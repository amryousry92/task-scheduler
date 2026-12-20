package com.example.scheduler.job.infrastructure.persistence;

import static com.example.scheduler.shared.jdbc.Rows.instant;
import static com.example.scheduler.shared.jdbc.Rows.timestamp;

import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.IdempotencyConflictException;
import com.example.scheduler.job.domain.Job;
import com.example.scheduler.job.domain.JobState;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.shared.Ids;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public final class JdbcJobRepository implements JobRepository {

    // ON CONFLICT DO NOTHING waits for a concurrent insert of the same key to commit or roll back,
    // so the follow-up SELECT always sees the winner.
    private static final String INSERT = """
            INSERT INTO jobs (id, queue, job_type, priority, payload, idempotency_key, state, run_at, max_attempts)
            VALUES (?, ?, ?, ?, ?::jsonb, ?, 'PENDING', COALESCE(?, now()), ?)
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
