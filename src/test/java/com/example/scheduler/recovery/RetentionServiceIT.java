package com.example.scheduler.recovery;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.observability.SchedulerMetrics;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RetentionServiceIT {

    private final JdbcJobRepository jobs =
            new JdbcJobRepository(new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5)), 3);

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @Test
    void deletesOnlyOldFinishedJobsWithTheirHistory() {
        UUID oldCompleted = job("old-completed", "COMPLETED", "20 days");
        UUID oldCancelled = job("old-cancelled", "CANCELLED", "20 days");
        UUID recentCompleted = job("recent-completed", "COMPLETED", "1 day");
        UUID oldDead = job("old-dead", "DEAD_LETTER", "20 days");
        UUID oldPending = job("old-pending", "PENDING", "20 days");
        Sql.update("INSERT INTO job_attempts (job_id, attempt_no, lease_token, worker_id, started_at, outcome) "
                + "VALUES (?, 1, 1, 'w', now(), 'COMPLETED')", oldCompleted);

        // Batch of 1 forces several batches in one pass.
        var service = new RetentionService(jobs,
                new RetentionProperties(true, Duration.ofDays(14), Duration.ofHours(1), 1, 10), SchedulerMetrics.noop());

        assertThat(service.pass()).isEqualTo(2);

        assertThat(Sql.rows("SELECT id FROM jobs ORDER BY idempotency_key")).extracting(r -> r.get("id"))
                .containsExactlyInAnyOrder(recentCompleted, oldDead, oldPending);
        assertThat(Sql.count("SELECT count(*) FROM jobs WHERE id IN (?, ?)", oldCompleted, oldCancelled)).isZero();
        assertThat(Sql.count("SELECT count(*) FROM job_attempts")).as("history deleted with its job").isZero();
    }

    @Test
    void deletedKeyCanBeSubmittedAgain() {
        job("k", "COMPLETED", "20 days");
        new RetentionService(jobs, new RetentionProperties(true, Duration.ofDays(14), Duration.ofHours(1), 100, 1),
                SchedulerMetrics.noop()).pass();

        assertThat(jobs.submit(OpContext.background(), new NewJob("q", "t", 0, "{}", "k", null, null)).created()).isTrue();
    }

    private UUID job(String key, String state, String age) {
        UUID id = jobs.submit(OpContext.background(), new NewJob("q", "t", 0, "{}", key, null, null)).jobId();
        String dead = state.equals("DEAD_LETTER") ? ", dead_reason = 'MAX_ATTEMPTS', dead_at = now()" : "";
        Sql.update("UPDATE jobs SET state = ?, updated_at = now() - ?::interval" + dead + " WHERE id = ?", state, age, id);
        return id;
    }
}
