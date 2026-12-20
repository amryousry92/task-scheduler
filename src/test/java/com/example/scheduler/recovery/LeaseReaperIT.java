package com.example.scheduler.recovery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.infrastructure.persistence.JdbcLeaseRepository;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import com.example.scheduler.support.TestHandler;
import com.example.scheduler.support.TestWorkerSettings;
import com.example.scheduler.worker.WorkerPool;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class LeaseReaperIT {

    private final Jdbc jdbc = new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5));
    private final JdbcJobRepository jobs = new JdbcJobRepository(jdbc, 3);
    private final AttemptService attempts = new AttemptService(new JdbcLeaseRepository(jdbc),
            new RetryPolicy(3, Duration.ofMillis(10), Duration.ofMillis(50)), new Random(1));
    private final LeaseReaper reaper = new LeaseReaper(attempts,
            new ReaperProperties(true, Duration.ofMillis(100), 50, 10, Duration.ofSeconds(2)));
    private WorkerPool pool;

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @AfterEach
    void stop() {
        reaper.stop();
        if (pool != null) {
            pool.stop();
        }
    }

    @Test
    void crashedWorkersJobIsRequeuedAndFinishedByAnotherWorker() {
        UUID id = jobs.submit(OpContext.background(), new NewJob("jobs", "work", 0, "{}", "k", null, null)).jobId();
        // A worker claims with a short lease and then "crashes": it never heartbeats or finishes.
        attempts.claim(OpContext.background(), "jobs", "crashed-worker", 1, Duration.ofMillis(300));
        var runs = new AtomicInteger();
        pool = new WorkerPool(attempts, new HandlerRegistry(List.of(new TestHandler("work", ctx -> runs.incrementAndGet()))),
                new TestWorkerSettings().build(), "healthy-worker");
        pool.start();
        reaper.start();

        await().atMost(Duration.ofSeconds(10))
                .until(() -> "COMPLETED".equals(Sql.one("SELECT state FROM jobs WHERE id = ?", id).get("state")));

        assertThat(runs).hasValue(1);
        assertThat(Sql.rows("SELECT outcome, worker_id FROM job_attempts WHERE job_id = ? ORDER BY lease_token", id))
                .extracting(r -> r.get("outcome") + "/" + r.get("worker_id"))
                .containsExactly("LEASE_EXPIRED/crashed-worker", "COMPLETED/healthy-worker");
        assertThat(reaper.requeuedTotal()).isEqualTo(1);
    }

    @Test
    void manyExpiredLeasesAreReapedInBatches() {
        for (int i = 0; i < 120; i++) {
            jobs.submit(OpContext.background(), new NewJob("jobs", "work", 0, "{}", "k" + i, null, null));
        }
        attempts.claim(OpContext.background(), "jobs", "crashed-worker", 120, Duration.ofMillis(200));
        reaper.start();

        await().atMost(Duration.ofSeconds(10)).until(() -> Sql.count("SELECT count(*) FROM jobs WHERE state = 'RETRYING'") == 120);
        assertThat(Sql.count("SELECT count(*) FROM job_attempts WHERE outcome = 'LEASE_EXPIRED'")).isEqualTo(120);
    }
}
