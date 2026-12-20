package com.example.scheduler.job.infrastructure.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.scheduler.job.domain.IdempotencyConflictException;
import com.example.scheduler.job.domain.JobState;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.shared.jdbc.Jdbc;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.Sql;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcJobRepositoryIT {

    private final JdbcJobRepository repository =
            new JdbcJobRepository(new Jdbc(PostgresTestSupport.dataSource(), Duration.ofSeconds(5)), 5);
    private final OpContext ctx = OpContext.background();

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @Test
    void submitStoresPendingJobWithDefaults() {
        SubmitResult result = repository.submit(ctx, job("k1", "{\"a\": 1}"));

        assertThat(result.created()).isTrue();
        assertThat(result.jobId().version()).isEqualTo(7);
        var stored = repository.findById(ctx, result.jobId()).orElseThrow();
        assertThat(stored.state()).isEqualTo(JobState.PENDING);
        assertThat(stored.attempts()).isZero();
        assertThat(stored.maxAttempts()).isEqualTo(5);
        assertThat(stored.leaseToken()).isZero();
        assertThat(stored.runAt()).isNotNull();
    }

    @Test
    void sameKeyAndSemanticallyEqualPayloadReturnsExistingJob() {
        SubmitResult first = repository.submit(ctx, job("k1", "{\"a\": 1, \"b\": [1, 2]}"));
        SubmitResult second = repository.submit(ctx, job("k1", "{ \"b\":[1,2],   \"a\":1 }"));

        assertThat(second.created()).isFalse();
        assertThat(second.jobId()).isEqualTo(first.jobId());
        assertThat(Sql.count("SELECT count(*) FROM jobs")).isEqualTo(1);
    }

    @Test
    void sameKeyWithDifferentPayloadIsAConflict() {
        SubmitResult first = repository.submit(ctx, job("k1", "{\"a\": 1}"));

        assertThatThrownBy(() -> repository.submit(ctx, job("k1", "{\"a\": 2}")))
                .isInstanceOfSatisfying(IdempotencyConflictException.class,
                        e -> assertThat(e.existingJobId()).isEqualTo(first.jobId()));
    }

    @Test
    void sameKeyInAnotherQueueIsAnotherJob() {
        repository.submit(ctx, job("k1", "{}"));
        var other = new NewJob("other-queue", "email", 0, "{}", "k1", null, null);
        assertThat(repository.submit(ctx, other).created()).isTrue();
    }

    @Test
    void concurrentSubmitsWithOneKeyCreateOneRow() throws Exception {
        int threads = 20;
        var start = new CountDownLatch(1);
        List<Future<SubmitResult>> results = new ArrayList<>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < threads; i++) {
                results.add(executor.submit(() -> {
                    start.await();
                    return repository.submit(ctx, job("same-key", "{\"n\": 1}"));
                }));
            }
            start.countDown();
        }
        List<UUID> ids = new ArrayList<>();
        int created = 0;
        for (Future<SubmitResult> f : results) {
            ids.add(f.get().jobId());
            created += f.get().created() ? 1 : 0;
        }
        assertThat(created).isEqualTo(1);
        assertThat(ids).containsOnly(ids.getFirst());
        assertThat(Sql.count("SELECT count(*) FROM jobs")).isEqualTo(1);
    }

    @Test
    void explicitRunAtAndMaxAttemptsAreStored() {
        Instant later = Instant.now().plus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MICROS);
        var id = repository.submit(ctx, new NewJob("q", "t", 3, "{}", "k", 9, later)).jobId();
        var stored = repository.findById(ctx, id).orElseThrow();
        assertThat(stored.runAt()).isEqualTo(later);
        assertThat(stored.maxAttempts()).isEqualTo(9);
        assertThat(stored.priority()).isEqualTo(3);
    }

    @Test
    void invalidJsonIsRejectedByTheDatabase() {
        assertThatThrownBy(() -> repository.submit(ctx, job("bad", "{not json")))
                .hasMessageContaining("json");
    }

    private static NewJob job(String key, String payload) {
        return new NewJob("emails", "send-email", 0, payload, key, null, null);
    }
}
