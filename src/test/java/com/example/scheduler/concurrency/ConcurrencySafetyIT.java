package com.example.scheduler.concurrency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.infrastructure.persistence.JdbcLeaseRepository;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.recovery.LeaseReaper;
import com.example.scheduler.recovery.ReaperProperties;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import com.example.scheduler.support.TestHandler;
import com.example.scheduler.support.TestWorkerSettings;
import com.example.scheduler.worker.WorkerPool;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Ten independent workers (separate pools, ids and pollers, as if on ten machines) compete for the
 * same 500 jobs in one real Postgres, with a reaper running alongside. Every job must run exactly once.
 */
class ConcurrencySafetyIT {

    private static final int WORKERS = 10;
    private static final int JOBS = 500;

    private final Jdbc jdbc = new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5));
    private final AttemptService attempts = new AttemptService(new JdbcLeaseRepository(jdbc),
            new RetryPolicy(3, Duration.ofSeconds(1), Duration.ofSeconds(5)), new Random());
    private final List<WorkerPool> pools = new ArrayList<>();
    private final LeaseReaper reaper = new LeaseReaper(attempts,
            new ReaperProperties(true, Duration.ofMillis(100), 100, 10, Duration.ofSeconds(2)));

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @AfterEach
    void stop() {
        reaper.stop();
        pools.forEach(WorkerPool::stop);
    }

    @Test
    void tenWorkersFiveHundredJobsZeroDuplicateExecutions() {
        var jobs = new JdbcJobRepository(jdbc, 3);
        for (int i = 0; i < JOBS; i++) {
            jobs.submit(OpContext.background(), new NewJob("contended", "work", 0, "{}", "job-" + i, null, null));
        }
        Map<UUID, AtomicInteger> executions = new ConcurrentHashMap<>();
        var handler = new TestHandler("work", ctx -> {
            executions.computeIfAbsent(ctx.jobId(), k -> new AtomicInteger()).incrementAndGet();
            Thread.sleep(ThreadLocalRandom.current().nextInt(0, 5));
        });
        var settings = new TestWorkerSettings();
        settings.queue = "contended";
        settings.concurrency = 8;
        settings.pollMin = Duration.ofMillis(5);
        for (int w = 0; w < WORKERS; w++) {
            var pool = new WorkerPool(attempts, new HandlerRegistry(List.of(handler)), settings.build(), "worker-" + w);
            pools.add(pool);
        }
        reaper.start();
        pools.forEach(WorkerPool::start);

        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200))
                .until(() -> Sql.count("SELECT count(*) FROM jobs WHERE state = 'COMPLETED'") == JOBS);

        assertThat(executions).hasSize(JOBS);
        assertThat(executions.values()).allSatisfy(count -> assertThat(count).hasValue(1));
        assertThat(Sql.count("SELECT count(*) FROM job_attempts")).isEqualTo(JOBS);
        assertThat(Sql.count("SELECT count(DISTINCT job_id) FROM job_attempts WHERE outcome = 'COMPLETED'")).isEqualTo(JOBS);
        assertThat(Sql.count("SELECT count(*) FROM jobs WHERE lease_token = 1 AND attempts = 1")).isEqualTo(JOBS);
        long workersUsed = Sql.count("SELECT count(DISTINCT worker_id) FROM job_attempts");
        assertThat(workersUsed).as("work spread across competing workers").isGreaterThanOrEqualTo(5);
    }
}
