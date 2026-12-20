package com.example.scheduler.shared.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.scheduler.shared.DeadlineExceededException;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.OperationCancelledException;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcCancellationIT {

    private static final String SLEEP = "SELECT pg_sleep(30)";

    private final Jdbc jdbc = new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(60));

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @Test
    void cancellingTheContextStopsTheRunningQuery() {
        var ctx = OpContext.background();
        try (var scheduler = Executors.newSingleThreadScheduledExecutor()) {
            scheduler.schedule(ctx::cancel, 300, TimeUnit.MILLISECONDS);
            long start = System.nanoTime();

            assertThatThrownBy(() -> jdbc.query(ctx, SLEEP, Binder.NONE, rs -> 1))
                    .isInstanceOf(OperationCancelledException.class);

            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void deadlineStopsTheRunningQuery() {
        long start = System.nanoTime();
        try (var ctx = OpContext.withDeadline(Duration.ofMillis(300))) {
            assertThatThrownBy(() -> jdbc.query(ctx, SLEEP, Binder.NONE, rs -> 1))
                    .isInstanceOf(DeadlineExceededException.class);
        }
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
    }

    @Test
    void cancelledTransactionIsRolledBack() {
        var ctx = OpContext.background();
        try (var scheduler = Executors.newSingleThreadScheduledExecutor()) {
            scheduler.schedule(ctx::cancel, 300, TimeUnit.MILLISECONDS);

            assertThatThrownBy(() -> jdbc.inTransaction(ctx, c -> {
                jdbc.update(ctx, c, """
                        INSERT INTO jobs (id, queue, job_type, payload, idempotency_key, max_attempts)
                        VALUES (gen_random_uuid(), 'q', 't', '{}', 'k', 1)""", Binder.NONE);
                return jdbc.query(ctx, c, SLEEP, Binder.NONE, rs -> 1);
            })).isInstanceOf(OperationCancelledException.class);
        }
        assertThat(Sql.count("SELECT count(*) FROM jobs")).isZero();
    }

    @Test
    void alreadyCancelledContextFailsBeforeTouchingTheDatabase() {
        var ctx = OpContext.background();
        ctx.cancel();
        assertThatThrownBy(() -> jdbc.query(ctx, "SELECT 1", Binder.NONE, rs -> 1))
                .isInstanceOf(OperationCancelledException.class)
                .hasNoCause();
    }

    @Test
    void serverStatementTimeoutSurfacesAsStorageTimeout() {
        var ctx = OpContext.background();
        assertThatThrownBy(() -> jdbc.withConnection(ctx, c -> {
            jdbc.update(ctx, c, "SET statement_timeout = 200", Binder.NONE);
            try {
                return jdbc.query(ctx, c, SLEEP, Binder.NONE, rs -> 1);
            } finally {
                jdbc.update(ctx, c, "RESET statement_timeout", Binder.NONE);
            }
        })).isInstanceOfSatisfying(StorageException.class, e -> assertThat(e.isTimeout()).isTrue());
    }
}
