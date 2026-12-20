package com.example.scheduler.concurrency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.infrastructure.persistence.JdbcLeaseRepository;
import com.example.scheduler.handler.HandlerRegistry;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.recovery.LeaseReaper;
import com.example.scheduler.recovery.ReaperProperties;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.AppProcess;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import com.example.scheduler.support.TestHandler;
import com.example.scheduler.support.TestWorkerSettings;
import com.example.scheduler.worker.WorkerPool;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A real worker process is SIGKILLed in the middle of a job (no shutdown hook, no release). Another
 * worker must pick the job up once the lease expires, and the history must show both attempts.
 */
class WorkerCrashRecoveryIT {

    private static final Duration LEASE_TTL = Duration.ofSeconds(3);

    private final Jdbc jdbc = new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5));
    private final AttemptService attempts = new AttemptService(new JdbcLeaseRepository(jdbc),
            new RetryPolicy(3, Duration.ofMillis(10), Duration.ofMillis(50)), new Random());

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @Test
    void jobOfAKilledWorkerIsRecoveredByAnotherWorker() throws Exception {
        String jobId;
        try (var victim = AppProcess.start(
                "--scheduler.demo-handlers.enabled=true",
                "--scheduler.worker.id=crash-victim",
                "--scheduler.worker.queues[0].name=crash",
                "--scheduler.worker.queues[0].concurrency=1",
                "--scheduler.worker.queues[0].job-timeout=5m",
                "--scheduler.worker.lease-ttl=" + LEASE_TTL.toSeconds() + "s",
                "--scheduler.worker.heartbeat-interval=500ms",
                "--scheduler.worker.self-fence-margin=1s",
                "--scheduler.worker.poll-interval-max=200ms",
                "--scheduler.reaper.enabled=false")) {
            jobId = submit(victim, "{\"queue\":\"crash\",\"type\":\"demo.sleep\",\"payload\":{\"ms\":60000}}");
            await().atMost(Duration.ofSeconds(10)).until(() -> "crash-victim".equals(job(jobId).get("lease_owner")));

            // Heartbeats keep the 3 s lease alive while the victim is healthy.
            Thread.sleep(LEASE_TTL.plusSeconds(1).toMillis());
            assertThat(job(jobId)).containsEntry("state", "RUNNING").containsEntry("lease_token", 1L);

            victim.signal("KILL");
            assertThat(victim.process().waitFor(10, TimeUnit.SECONDS)).isTrue();
            assertThat(victim.process().exitValue()).isEqualTo(137);
        }
        long killedAt = System.nanoTime();

        var runs = new AtomicInteger();
        var settings = new TestWorkerSettings();
        settings.queue = "crash";
        var rescuer = new WorkerPool(attempts,
                new HandlerRegistry(List.of(new TestHandler("demo.sleep", ctx -> runs.incrementAndGet()))),
                settings.build(), "rescuer");
        var reaper = new LeaseReaper(attempts, new ReaperProperties(true, Duration.ofMillis(200), 10, 1, Duration.ofSeconds(2)));
        rescuer.start();
        reaper.start();
        try {
            await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100))
                    .until(() -> "COMPLETED".equals(job(jobId).get("state")));
        } finally {
            reaper.stop();
            rescuer.stop();
        }

        Duration recovery = Duration.ofNanos(System.nanoTime() - killedAt);
        assertThat(recovery).as("recovered within lease TTL + reaper interval + slack (wide for slow CI runners)")
                .isLessThan(LEASE_TTL.plusSeconds(10));
        assertThat(runs).hasValue(1);
        assertThat(job(jobId)).containsEntry("attempts", 2).containsEntry("lease_token", 2L);
        assertThat(Sql.rows("SELECT outcome, worker_id FROM job_attempts WHERE job_id = ?::uuid ORDER BY lease_token", jobId))
                .extracting(r -> r.get("outcome") + "/" + r.get("worker_id"))
                .containsExactly("LEASE_EXPIRED/crash-victim", "COMPLETED/rescuer");
    }

    private static Map<String, Object> job(String id) {
        return Sql.one("SELECT * FROM jobs WHERE id = ?::uuid", id);
    }

    private static String submit(AppProcess app, String body) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(app.url("/jobs")))
                        .header("Content-Type", "application/json").header("Idempotency-Key", "crash-job")
                        .header("X-API-Key", AppProcess.API_KEY)
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
        Matcher m = Pattern.compile("\"id\":\"([0-9a-f-]{36})\"").matcher(response.body());
        assertThat(m.find()).isTrue();
        return m.group(1);
    }
}
