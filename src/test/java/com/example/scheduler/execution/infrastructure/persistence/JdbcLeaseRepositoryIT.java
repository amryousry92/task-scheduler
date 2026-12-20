package com.example.scheduler.execution.infrastructure.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.execution.application.AttemptService.FailureResult;
import com.example.scheduler.execution.domain.FailureDecision;
import com.example.scheduler.execution.domain.Lease;
import com.example.scheduler.execution.domain.LeasedJob;
import com.example.scheduler.execution.domain.ReapResult;
import com.example.scheduler.execution.domain.ReleaseOutcome;
import com.example.scheduler.execution.domain.RenewResult;
import com.example.scheduler.handler.NonRetryableException;
import com.example.scheduler.job.domain.DeadReason;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.RetryPolicy;
import com.example.scheduler.job.infrastructure.persistence.JdbcJobRepository;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import java.time.Duration;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcLeaseRepositoryIT {

    private static final Duration TTL = Duration.ofSeconds(30);
    private static final String QUEUE = "emails";

    private final Jdbc jdbc = new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5));
    private final JdbcJobRepository jobs = new JdbcJobRepository(jdbc, 3);
    private final JdbcLeaseRepository leases = new JdbcLeaseRepository(jdbc);
    private final RetryPolicy policy = new RetryPolicy(3, Duration.ofSeconds(10), Duration.ofMinutes(5));
    private final AttemptService attempts = new AttemptService(leases, policy, new Random(1));
    private final OpContext ctx = OpContext.background();

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    // --- claim ---------------------------------------------------------------------------------

    @Test
    void claimMovesJobToRunningAndIssuesFirstToken() {
        UUID id = submit("k1");

        List<LeasedJob> claimed = attempts.claim(ctx, QUEUE, "worker-a", 10, TTL);

        assertThat(claimed).hasSize(1);
        LeasedJob job = claimed.getFirst();
        assertThat(job.lease().jobId()).isEqualTo(id);
        assertThat(job.lease().token()).isEqualTo(1);
        assertThat(job.lease().owner()).isEqualTo("worker-a");
        assertThat(job.attempts()).isEqualTo(1);
        assertThat(job.payloadJson()).isEqualTo("{\"to\": \"k1\"}");
        Map<String, Object> row = jobRow(id);
        assertThat(row).containsEntry("state", "RUNNING").containsEntry("lease_owner", "worker-a");
        assertThat((Timestamp) row.get("lease_expires_at")).isAfter((Timestamp) row.get("lease_acquired_at"));
    }

    @Test
    void claimReturnsTheStoredTraceContext() {
        var context = Map.of("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "tracestate", "v=1");
        jobs.submit(ctx, new NewJob(QUEUE, "t", 0, "{}", "traced", null, null, context));
        submit("untraced");

        List<LeasedJob> claimed = attempts.claim(ctx, QUEUE, "w", 10, TTL);

        assertThat(claimed).extracting(LeasedJob::traceContext).containsExactlyInAnyOrder(context, Map.of());
        assertThat(Sql.count("SELECT count(*) FROM jobs WHERE trace_context IS NULL")).isEqualTo(1);
    }

    @Test
    void claimSkipsFutureRunningAndOtherQueueJobs() {
        submit("due");
        jobs.submit(ctx, new NewJob(QUEUE, "t", 0, "{}", "future", null, java.time.Instant.now().plusSeconds(3600)));
        jobs.submit(ctx, new NewJob("other", "t", 0, "{}", "other-queue", null, null));

        assertThat(attempts.claim(ctx, QUEUE, "w", 10, TTL)).hasSize(1);
        assertThat(attempts.claim(ctx, QUEUE, "w", 10, TTL)).isEmpty();
    }

    @Test
    void claimRespectsLimitAndPriority() {
        jobs.submit(ctx, new NewJob(QUEUE, "t", 0, "{}", "low", null, null));
        jobs.submit(ctx, new NewJob(QUEUE, "t", 10, "{}", "high", null, null));
        jobs.submit(ctx, new NewJob(QUEUE, "t", 5, "{}", "mid", null, null));

        List<LeasedJob> first = attempts.claim(ctx, QUEUE, "w", 1, TTL);

        assertThat(first).singleElement().satisfies(j -> assertThat(j.priority()).isEqualTo(10));
    }

    @Test
    void concurrentWorkersNeverClaimTheSameJob() throws Exception {
        int jobCount = 400;
        int workers = 8;
        for (int i = 0; i < jobCount; i++) {
            submit("job-" + i);
        }
        var claimed = new ConcurrentLinkedQueue<Lease>();
        var start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int w = 0; w < workers; w++) {
                String owner = "worker-" + w;
                executor.submit(() -> {
                    start.await();
                    List<LeasedJob> batch;
                    do {
                        batch = leases.claim(ctx, QUEUE, owner, 7, TTL);
                        batch.forEach(j -> claimed.add(j.lease()));
                    } while (!batch.isEmpty());
                    return null;
                });
            }
            start.countDown();
        }

        assertThat(claimed).hasSize(jobCount);
        assertThat(claimed.stream().map(Lease::jobId).distinct()).hasSize(jobCount);
        assertThat(Sql.count("SELECT count(*) FROM jobs WHERE state = 'RUNNING' AND attempts = 1 AND lease_token = 1"))
                .isEqualTo(jobCount);
        // every job's lease owner is the worker that got it back from claim
        for (Lease lease : claimed) {
            assertThat(jobRow(lease.jobId()).get("lease_owner")).isEqualTo(lease.owner());
        }
    }

    // --- renew -----------------------------------------------------------------------------------

    @Test
    void renewExtendsHeldLeasesAndReportsLostOnes() {
        submit("a");
        submit("b");
        List<LeasedJob> claimed = attempts.claim(ctx, QUEUE, "w", 10, Duration.ofSeconds(5));
        Lease held = claimed.get(0).lease();
        Lease stale = new Lease(claimed.get(1).lease().jobId(), 99, "w", claimed.get(1).lease().expiresAt());
        Sql.update("UPDATE jobs SET cancel_requested = true WHERE id = ?", held.jobId());
        var before = (Timestamp) jobRow(held.jobId()).get("lease_expires_at");

        RenewResult result = attempts.renew(ctx, List.of(held, stale), Duration.ofMinutes(10));

        assertThat(result.renewed()).containsExactly(held.jobId());
        assertThat(result.lost()).containsExactly(stale.jobId());
        assertThat(result.cancelRequested()).containsExactly(held.jobId());
        assertThat((Timestamp) jobRow(held.jobId()).get("lease_expires_at")).isAfter(before);
    }

    // --- complete --------------------------------------------------------------------------------

    @Test
    void completeFinishesJobAndRecordsAttempt() {
        UUID id = submit("k");
        Lease lease = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst().lease();

        assertThat(attempts.complete(ctx, lease)).isTrue();

        assertThat(jobRow(id)).containsEntry("state", "COMPLETED").containsEntry("lease_owner", null)
                .containsEntry("lease_expires_at", null);
        assertThat(jobRow(id).get("completed_at")).isNotNull();
        assertThat(attemptRows(id)).singleElement().satisfies(a -> assertThat(a)
                .containsEntry("outcome", "COMPLETED").containsEntry("attempt_no", 1)
                .containsEntry("lease_token", 1L).containsEntry("worker_id", "w"));
    }

    @Test
    void completingTwiceIsRejectedTheSecondTime() {
        submit("k");
        Lease lease = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst().lease();
        assertThat(attempts.complete(ctx, lease)).isTrue();
        assertThat(attempts.complete(ctx, lease)).isFalse();
    }

    // --- failures --------------------------------------------------------------------------------

    @Test
    void retryableFailureMovesToRetryingWithBackoff() {
        UUID id = submit("k");
        LeasedJob job = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst();

        FailureResult result = attempts.fail(ctx, job, new IllegalStateException("downstream 503"));

        assertThat(result.applied()).isTrue();
        assertThat(result.decision()).isInstanceOf(FailureDecision.Retry.class);
        Duration delay = ((FailureDecision.Retry) result.decision()).delay();
        assertThat(delay).isBetween(Duration.ZERO, policy.ceiling(1));
        Map<String, Object> row = jobRow(id);
        assertThat(row).containsEntry("state", "RETRYING").containsEntry("lease_owner", null)
                .containsEntry("last_outcome", "FAILED_RETRYABLE")
                .containsEntry("last_error_type", "java.lang.IllegalStateException")
                .containsEntry("last_error_message", "downstream 503");
        assertThat(Sql.one("SELECT run_at >= now() + (? * interval '1 millisecond') - interval '1 second' AS ok FROM jobs WHERE id = ?",
                delay.toMillis(), id)).containsEntry("ok", true);
        assertThat(attemptRows(id)).singleElement().satisfies(a -> assertThat(a)
                .containsEntry("outcome", "FAILED_RETRYABLE")
                .containsEntry("error_message", "downstream 503"));
        assertThat((String) attemptRows(id).getFirst().get("error_detail")).contains("JdbcLeaseRepositoryIT");
    }

    @Test
    void retryingJobIsClaimedAgainWithNextToken() {
        UUID id = submit("k");
        LeasedJob first = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst();
        attempts.fail(ctx, first, new RuntimeException("boom"));
        makeDue(id);

        LeasedJob second = attempts.claim(ctx, QUEUE, "w2", 1, TTL).getFirst();

        assertThat(second.lease().token()).isEqualTo(2);
        assertThat(second.attempts()).isEqualTo(2);
    }

    @Test
    void lastAttemptFailureGoesToDeadLetterWithEntry() {
        UUID id = submit("k");
        LeasedJob job = null;
        for (int attempt = 1; attempt <= 3; attempt++) {
            makeDue(id);
            job = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst();
            if (attempt < 3) {
                attempts.fail(ctx, job, new RuntimeException("fail " + attempt));
            }
        }

        FailureResult result = attempts.fail(ctx, job, new RuntimeException("fail 3"));

        assertThat(result.decision()).isEqualTo(new FailureDecision.DeadLetter(DeadReason.MAX_ATTEMPTS));
        assertThat(jobRow(id)).containsEntry("state", "DEAD_LETTER").containsEntry("dead_reason", "MAX_ATTEMPTS")
                .containsEntry("last_error_message", "fail 3").containsEntry("lease_owner", null);
        assertThat(attemptRows(id)).extracting(a -> a.get("outcome"))
                .containsExactly("FAILED_RETRYABLE", "FAILED_RETRYABLE", "FAILED_RETRYABLE");
        assertThat(deadLetterRows(id)).singleElement().satisfies(d -> assertThat(d)
                .containsEntry("reason", "MAX_ATTEMPTS").containsEntry("attempts", 3)
                .containsEntry("lease_token", 3L).containsEntry("queue", QUEUE)
                .containsEntry("error_message", "fail 3"));
    }

    @Test
    void nonRetryableFailureGoesToDeadLetterOnFirstAttempt() {
        UUID id = submit("k");
        LeasedJob job = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst();

        FailureResult result = attempts.fail(ctx, job,
                new RuntimeException("wrapped", new NonRetryableException("invalid address")));

        assertThat(result.decision()).isEqualTo(new FailureDecision.DeadLetter(DeadReason.NON_RETRYABLE));
        assertThat(jobRow(id)).containsEntry("state", "DEAD_LETTER").containsEntry("dead_reason", "NON_RETRYABLE")
                .containsEntry("last_error_message", "invalid address");
        assertThat(attemptRows(id)).singleElement().satisfies(a -> assertThat(a).containsEntry("outcome", "FAILED_PERMANENT"));
        assertThat(deadLetterRows(id)).singleElement().satisfies(d -> assertThat(d).containsEntry("reason", "NON_RETRYABLE"));
    }

    // --- fencing ---------------------------------------------------------------------------------

    @Test
    void staleWorkerIsFencedOutAfterReclaim() {
        UUID id = submit("k");
        LeasedJob zombie = attempts.claim(ctx, QUEUE, "worker-a", 1, TTL).getFirst();
        expire(id);
        assertThat(attempts.reapExpired(ctx, 10)).isEqualTo(new ReapResult(1, 0));
        makeDue(id);
        LeasedJob current = attempts.claim(ctx, QUEUE, "worker-b", 1, TTL).getFirst();
        assertThat(current.lease().token()).isEqualTo(zombie.lease().token() + 1);

        assertThat(attempts.complete(ctx, zombie.lease())).isFalse();
        assertThat(attempts.fail(ctx, zombie, new RuntimeException("late")).applied()).isFalse();
        assertThat(attempts.renew(ctx, List.of(zombie.lease()), TTL).lost()).containsExactly(id);

        assertThat(jobRow(id)).containsEntry("state", "RUNNING").containsEntry("lease_owner", "worker-b")
                .containsEntry("lease_token", 2L);
        assertThat(attempts.complete(ctx, current.lease())).isTrue();
        assertThat(attemptRows(id)).extracting(a -> a.get("outcome")).containsExactly("LEASE_EXPIRED", "COMPLETED");
    }

    @Test
    void writeAfterReapButBeforeReclaimIsRejected() {
        UUID id = submit("k");
        LeasedJob zombie = attempts.claim(ctx, QUEUE, "worker-a", 1, TTL).getFirst();
        expire(id);
        attempts.reapExpired(ctx, 10);

        assertThat(attempts.complete(ctx, zombie.lease())).isFalse();
        assertThat(jobRow(id)).containsEntry("state", "RETRYING");
    }

    @Test
    void cancelRequestedWhileRunningWinsOverRetry() {
        UUID id = submit("k");
        LeasedJob job = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst();
        Sql.update("UPDATE jobs SET cancel_requested = true WHERE id = ?", id);

        attempts.fail(ctx, job, new RuntimeException("boom"));

        assertThat(jobRow(id)).containsEntry("state", "CANCELLED").containsEntry("lease_owner", null);
    }

    // --- release ---------------------------------------------------------------------------------

    @Test
    void releaseReturnsJobToPendingAndRefundsTheAttempt() {
        UUID id = submit("k");
        Lease lease = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst().lease();

        assertThat(attempts.release(ctx, lease, 3)).isEqualTo(ReleaseOutcome.RELEASED);

        assertThat(jobRow(id)).containsEntry("state", "PENDING").containsEntry("attempts", 0)
                .containsEntry("release_count", 1).containsEntry("lease_owner", null)
                .containsEntry("last_outcome", "RELEASED");
        assertThat(attemptRows(id)).singleElement().satisfies(a -> assertThat(a)
                .containsEntry("outcome", "RELEASED").containsEntry("attempt_no", 1));
        LeasedJob again = attempts.claim(ctx, QUEUE, "w2", 1, TTL).getFirst();
        assertThat(again.attempts()).isEqualTo(1);
        assertThat(again.lease().token()).isEqualTo(2);
    }

    @Test
    void releaseOverTheCapDeadLetters() {
        UUID id = submit("k");
        Sql.update("UPDATE jobs SET release_count = 3 WHERE id = ?", id);
        Lease lease = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst().lease();

        assertThat(attempts.release(ctx, lease, 3)).isEqualTo(ReleaseOutcome.DEAD_LETTERED);

        assertThat(jobRow(id)).containsEntry("state", "DEAD_LETTER").containsEntry("dead_reason", "RELEASE_CAP")
                .containsEntry("last_error_type", "ReleaseCap");
        assertThat(attemptRows(id)).singleElement().satisfies(a -> assertThat(a).containsEntry("outcome", "RELEASED"));
        assertThat(deadLetterRows(id)).singleElement().satisfies(d -> assertThat(d).containsEntry("reason", "RELEASE_CAP"));
    }

    @Test
    void releaseWithStaleTokenWritesNothing() {
        UUID id = submit("k");
        Lease lease = attempts.claim(ctx, QUEUE, "w", 1, TTL).getFirst().lease();
        Lease stale = new Lease(id, lease.token() + 1, "w", lease.expiresAt());

        assertThat(attempts.release(ctx, stale, 3)).isEqualTo(ReleaseOutcome.LOST);
        assertThat(jobRow(id)).containsEntry("state", "RUNNING").containsEntry("release_count", 0);
        assertThat(attemptRows(id)).isEmpty();
    }

    // --- reaper ----------------------------------------------------------------------------------

    @Test
    void reaperRetriesOrDeadLettersExpiredLeasesAndRecordsThem() {
        UUID retry = submit("retry");
        UUID dead = submit("dead");
        UUID healthy = submit("healthy");
        attempts.claim(ctx, QUEUE, "w", 10, TTL);
        Sql.update("UPDATE jobs SET attempts = max_attempts WHERE id = ?", dead);
        expire(retry);
        expire(dead);

        ReapResult result = attempts.reapExpired(ctx, 10);

        assertThat(result).isEqualTo(new ReapResult(1, 1));
        assertThat(jobRow(retry)).containsEntry("state", "RETRYING").containsEntry("last_outcome", "LEASE_EXPIRED")
                .containsEntry("last_error_type", "LeaseExpired");
        assertThat(jobRow(dead)).containsEntry("state", "DEAD_LETTER").containsEntry("dead_reason", "MAX_ATTEMPTS");
        assertThat(jobRow(healthy)).containsEntry("state", "RUNNING");
        assertThat(attemptRows(retry)).singleElement().satisfies(a -> assertThat(a)
                .containsEntry("outcome", "LEASE_EXPIRED").containsEntry("worker_id", "w"));
        assertThat(deadLetterRows(dead)).singleElement().satisfies(d -> assertThat(d).containsEntry("reason", "MAX_ATTEMPTS"));
    }

    @Test
    void concurrentReapersHandleEachExpiredLeaseOnce() throws Exception {
        for (int i = 0; i < 100; i++) {
            submit("j" + i);
        }
        attempts.claim(ctx, QUEUE, "w", 100, TTL);
        Sql.update("UPDATE jobs SET lease_expires_at = now() - interval '1 second'");
        var totals = new ConcurrentLinkedQueue<Integer>();
        var start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int r = 0; r < 4; r++) {
                executor.submit(() -> {
                    start.await();
                    ReapResult result;
                    do {
                        result = attempts.reapExpired(ctx, 9);
                        totals.add(result.total());
                    } while (result.total() > 0);
                    return null;
                });
            }
            start.countDown();
        }
        assertThat(totals.stream().mapToInt(Integer::intValue).sum()).isEqualTo(100);
        assertThat(Sql.count("SELECT count(*) FROM job_attempts WHERE outcome = 'LEASE_EXPIRED'")).isEqualTo(100);
        assertThat(Sql.count("SELECT count(*) FROM jobs WHERE state = 'RETRYING'")).isEqualTo(100);
    }

    // --- helpers ---------------------------------------------------------------------------------

    private UUID submit(String key) {
        return jobs.submit(ctx, new NewJob(QUEUE, "send-email", 0, "{\"to\": \"" + key + "\"}", key, null, null)).jobId();
    }

    private static void expire(UUID id) {
        Sql.update("UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = ?", id);
    }

    private static void makeDue(UUID id) {
        Sql.update("UPDATE jobs SET run_at = now() - interval '1 second' WHERE id = ?", id);
    }

    private static Map<String, Object> jobRow(UUID id) {
        return Sql.one("SELECT * FROM jobs WHERE id = ?", id);
    }

    private static List<Map<String, Object>> attemptRows(UUID id) {
        return Sql.rows("SELECT * FROM job_attempts WHERE job_id = ? ORDER BY lease_token", id);
    }

    private static List<Map<String, Object>> deadLetterRows(UUID id) {
        return Sql.rows("SELECT * FROM dead_letter_entries WHERE job_id = ?", id);
    }
}
