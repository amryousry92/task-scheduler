package com.example.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.infrastructure.persistence.JdbcLeaseRepository;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.handler.JobHandler;
import com.example.scheduler.handler.NonRetryableException;
import com.example.scheduler.job.domain.CancelOutcome;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import com.example.scheduler.support.TestHandler;
import com.example.scheduler.support.TestWorkerSettings;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class WorkerPoolIT {

    private static final Duration WAIT = Duration.ofSeconds(15);

    private final Jdbc jdbc = new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5));
    private final JdbcJobRepository jobs = new JdbcJobRepository(jdbc, 3);
    // Long backoff: a failed job stays RETRYING long enough to assert on it.
    private final AttemptService attempts = new AttemptService(new JdbcLeaseRepository(jdbc),
            new RetryPolicy(3, Duration.ofMinutes(1), Duration.ofMinutes(5)), new Random(1));
    private final TestWorkerSettings settings = new TestWorkerSettings();
    private final AtomicBoolean releaseStuckHandlers = new AtomicBoolean();
    private WorkerPool pool;

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @AfterEach
    void stopPool() {
        releaseStuckHandlers.set(true);
        if (pool != null) {
            pool.stop();
        }
    }

    @Test
    void runsJobsWithoutExceedingQueueConcurrency() {
        settings.concurrency = 3;
        var current = new AtomicInteger();
        var maxSeen = new AtomicInteger();
        start(new TestHandler("work", ctx -> {
            maxSeen.accumulateAndGet(current.incrementAndGet(), Math::max);
            try {
                Thread.sleep(100);
            } finally {
                current.decrementAndGet();
            }
        }));
        var maxRunningInDb = new AtomicInteger();
        var sampler = Thread.ofVirtual().start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                maxRunningInDb.accumulateAndGet(
                        (int) Sql.count("SELECT count(*) FROM jobs WHERE state = 'RUNNING'"), Math::max);
            }
        });
        for (int i = 0; i < 20; i++) {
            submit("work", "j" + i);
        }

        await().atMost(WAIT).until(() -> Sql.count("SELECT count(*) FROM jobs WHERE state = 'COMPLETED'") == 20);
        sampler.interrupt();

        assertThat(maxSeen.get()).isBetween(2, 3);
        assertThat(maxRunningInDb.get()).isLessThanOrEqualTo(3);
        assertThat(Sql.count("SELECT count(*) FROM job_attempts WHERE outcome = 'COMPLETED'")).isEqualTo(20);
    }

    @Test
    void handlerFailureIsRetriedLater() {
        start(new TestHandler("work", ctx -> {
            throw new IllegalStateException("downstream 503");
        }));
        UUID id = submit("work", "k");

        awaitState(id, "RETRYING");
        assertThat(job(id)).containsEntry("last_error_message", "downstream 503").containsEntry("attempts", 1);
    }

    @Test
    void nonRetryableFailureIsDeadLettered() {
        start(new TestHandler("work", ctx -> {
            throw new NonRetryableException("bad payload");
        }));
        UUID id = submit("work", "k");

        awaitState(id, "DEAD_LETTER");
        assertThat(job(id)).containsEntry("dead_reason", "NON_RETRYABLE");
    }

    @Test
    void jobTimeoutInterruptsHandlerAndRetries() {
        settings.jobTimeout = Duration.ofMillis(300);
        var interrupted = new AtomicBoolean();
        start(new TestHandler("slow", ctx -> {
            try {
                Thread.sleep(10_000);
            } catch (InterruptedException e) {
                interrupted.set(true);
                throw e;
            }
        }));
        long started = System.nanoTime();
        UUID id = submit("slow", "k");

        awaitState(id, "RETRYING");

        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
        assertThat(interrupted).isTrue();
        assertThat(job(id)).containsEntry("last_error_type", JobTimeoutException.class.getName());
        assertThat((String) job(id).get("last_error_message")).contains("PT0.3S").contains("InterruptedException");
    }

    @Test
    void heartbeatKeepsShortLeaseAliveWhileReaperRuns() {
        settings.leaseTtl = Duration.ofSeconds(1);
        settings.heartbeatInterval = Duration.ofMillis(150);
        settings.selfFenceMargin = Duration.ofMillis(300);
        start(new TestHandler("long", ctx -> Thread.sleep(2_500)));
        var reaper = Thread.ofVirtual().start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                attempts.reapExpired(OpContext.background(), 100);
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
        UUID id = submit("long", "k");

        try {
            awaitState(id, "COMPLETED");
        } finally {
            reaper.interrupt();
        }
        assertThat(Sql.rows("SELECT outcome FROM job_attempts WHERE job_id = ?", id))
                .extracting(r -> r.get("outcome")).containsExactly("COMPLETED");
    }

    @Test
    void lostLeaseCancelsHandlerAndDropsItsResult() throws InterruptedException {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        start(new TestHandler("long", ctx -> {
            started.countDown();
            try {
                Thread.sleep(30_000);
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }));
        UUID id = submit("long", "k");
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        // Another worker re-claimed the job: the token moved on.
        Sql.update("UPDATE jobs SET lease_token = lease_token + 1, lease_owner = 'other-worker' WHERE id = ?", id);

        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        await().atMost(WAIT).until(() -> pool.activeJobs() == 0);
        assertThat(job(id)).containsEntry("state", "RUNNING").containsEntry("lease_owner", "other-worker")
                .containsEntry("lease_token", 2L);
        assertThat(Sql.count("SELECT count(*) FROM job_attempts WHERE job_id = ?", id)).isZero();
    }

    @Test
    void cancelRequestStopsTheRunningHandlerAndRecordsCancelled() throws InterruptedException {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        start(new TestHandler("long", ctx -> {
            started.countDown();
            try {
                Thread.sleep(30_000);
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }));
        UUID id = submit("long", "k");
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(jobs.cancel(OpContext.background(), id)).isEqualTo(CancelOutcome.CANCEL_REQUESTED);

        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        awaitState(id, "CANCELLED");
        assertThat(job(id)).containsEntry("lease_owner", null).containsEntry("last_outcome", "CANCELLED");
        assertThat(Sql.rows("SELECT outcome FROM job_attempts WHERE job_id = ?", id))
                .extracting(r -> r.get("outcome")).containsExactly("CANCELLED");
    }

    @Test
    void jobWithoutHandlerIsRetriedNotDeadLettered() {
        start(new TestHandler("known", ctx -> { }));
        UUID id = submit("unknown-type", "k");

        awaitState(id, "RETRYING");
        assertThat(job(id)).containsEntry("last_error_type", NoHandlerException.class.getName());
    }

    @Test
    void shutdownWaitsForJobsThatFinishWithinTheDrainTimeout() throws InterruptedException {
        var started = new CountDownLatch(1);
        start(new TestHandler("work", ctx -> {
            started.countDown();
            Thread.sleep(400);
        }));
        UUID id = submit("work", "k");
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        pool.stop();

        assertThat(job(id)).containsEntry("state", "COMPLETED");
    }

    @Test
    void shutdownReleasesJobsStillRunningAfterTheDrainTimeout() throws InterruptedException {
        settings.drainTimeout = Duration.ofMillis(300);
        var started = new CountDownLatch(1);
        start(new TestHandler("long", ctx -> {
            started.countDown();
            Thread.sleep(30_000);
        }));
        UUID id = submit("long", "k");
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        long stopStarted = System.nanoTime();
        pool.stop();

        assertThat(Duration.ofNanos(System.nanoTime() - stopStarted)).isLessThan(Duration.ofSeconds(5));
        assertThat(job(id)).containsEntry("state", "PENDING").containsEntry("attempts", 0)
                .containsEntry("release_count", 1).containsEntry("lease_owner", null);
        assertThat(Sql.rows("SELECT outcome FROM job_attempts WHERE job_id = ?", id))
                .extracting(r -> r.get("outcome")).containsExactly("RELEASED");
    }

    @Test
    void shutdownDeadLettersJobsOverTheReleaseCap() throws InterruptedException {
        settings.drainTimeout = Duration.ofMillis(200);
        settings.releaseCap = 2;
        var started = new CountDownLatch(1);
        start(new TestHandler("long", ctx -> {
            started.countDown();
            Thread.sleep(30_000);
        }));
        UUID id = submit("long", "k");
        Sql.update("UPDATE jobs SET release_count = 2 WHERE id = ?", id);
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        pool.stop();

        assertThat(job(id)).containsEntry("state", "DEAD_LETTER").containsEntry("dead_reason", "RELEASE_CAP");
    }

    @Test
    void shutdownAbandonsHandlersThatIgnoreCancellationAndKeepsTheirLease() throws InterruptedException {
        settings.drainTimeout = Duration.ofMillis(200);
        settings.cancelGrace = Duration.ofMillis(300);
        var started = new CountDownLatch(1);
        start(new TestHandler("stubborn", ctx -> {
            started.countDown();
            while (!releaseStuckHandlers.get()) {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ignored) {
                    // deliberately ignores cancellation
                }
            }
        }));
        UUID id = submit("stubborn", "k");
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        long stopStarted = System.nanoTime();
        pool.stop();

        assertThat(Duration.ofNanos(System.nanoTime() - stopStarted)).isLessThan(Duration.ofSeconds(5));
        assertThat(pool.activeJobs()).isEqualTo(1);
        assertThat(job(id)).containsEntry("state", "RUNNING").containsEntry("lease_owner", "test-worker");
    }

    @Test
    void stoppedPoolClaimsNothing() throws InterruptedException {
        start(new TestHandler("work", ctx -> { }));
        pool.stop();
        UUID id = submit("work", "k");

        Thread.sleep(500);

        assertThat(job(id)).containsEntry("state", "PENDING");
    }

    private void start(JobHandler... handlers) {
        pool = new WorkerPool(attempts, new HandlerRegistry(List.of(handlers)), settings.build(), "test-worker");
        pool.start();
    }

    private UUID submit(String type, String key) {
        return jobs.submit(OpContext.background(), new NewJob(settings.queue, type, 0, "{}", key, null, null)).jobId();
    }

    private static Map<String, Object> job(UUID id) {
        return Sql.one("SELECT * FROM jobs WHERE id = ?", id);
    }

    private static void awaitState(UUID id, String state) {
        await().atMost(WAIT).pollInterval(Duration.ofMillis(50)).until(() -> state.equals(job(id).get("state")));
    }
}
