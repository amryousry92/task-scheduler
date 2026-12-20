package com.example.scheduler.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.scheduler.execution.application.AttemptService;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.shared.OpContext;
import com.example.scheduler.support.Http;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.RedisTestSupport;
import com.example.scheduler.support.Sql;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "scheduler.demo-handlers.enabled=true",
        "scheduler.worker.queues[0].name=obs",
        "scheduler.worker.queues[0].concurrency=2",
        "scheduler.worker.queues[0].job-timeout=30s",
        "scheduler.worker.poll-interval-max=200ms",
        "scheduler.reaper.interval=200ms",
        "scheduler.metrics.queue-depth-interval=200ms",
        "scheduler.retry.base-delay=200ms",
        "management.tracing.sampling.probability=1.0"})
@DirtiesContext
class ObservabilityIT {

    private static final InMemorySpanExporter SPANS = InMemorySpanExporter.create();
    private static final Pattern ID = Pattern.compile("\"id\":\"([0-9a-f-]{36})\"");

    @TestConfiguration
    static class CaptureSpans {
        // A processor, not an exporter bean, so spans are captured synchronously and only once.
        @Bean
        SpanProcessor captureSpans() {
            return SimpleSpanProcessor.create(SPANS);
        }
    }

    @DynamicPropertySource
    static void dependencies(DynamicPropertyRegistry registry) {
        var postgres = PostgresTestSupport.container();
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        var redis = RedisTestSupport.container();
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @LocalServerPort
    int port;

    @LocalManagementPort
    int managementPort;

    @Autowired
    AttemptService attempts;

    @Autowired
    JobRepository jobs;

    private final HttpClient client = HttpClient.newHttpClient();

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
        SPANS.reset();
    }

    @Test
    void clientTraceContinuesThroughSubmitIntoExecution() throws Exception {
        String traceId = HexFormat.of().formatHex(randomBytes(16));
        String clientSpanId = HexFormat.of().formatHex(randomBytes(8));

        String id = submit("trace-1", "{\"queue\":\"obs\",\"type\":\"demo.sleep\",\"payload\":{\"ms\":10}}",
                "00-" + traceId + "-" + clientSpanId + "-01");
        awaitState(id, "COMPLETED");

        await().atMost(Duration.ofSeconds(10)).until(() -> span("job.execute", traceId) != null);
        SpanData http = SPANS.getFinishedSpanItems().stream()
                .filter(s -> s.getTraceId().equals(traceId) && s.getKind() == SpanKind.SERVER)
                .findFirst().orElseThrow();
        SpanData submit = span("job.submit", traceId);
        SpanData execute = span("job.execute", traceId);

        assertThat(http.getParentSpanId()).isEqualTo(clientSpanId);
        assertThat(submit.getKind()).isEqualTo(SpanKind.PRODUCER);
        assertThat(submit.getParentSpanId()).isEqualTo(http.getSpanId());
        assertThat(execute.getKind()).isEqualTo(SpanKind.CONSUMER);
        assertThat(execute.getParentSpanId()).isEqualTo(submit.getSpanId());
        assertThat(execute.getAttributes().asMap().toString())
                .contains("job.id=" + id).contains("job.outcome=completed").contains("job.attempt=1");
        assertThat((String) Sql.one("SELECT trace_context::text AS tc FROM jobs WHERE id = ?::uuid", id).get("tc"))
                .contains(traceId).contains(submit.getSpanId());
    }

    @Test
    void everyAttemptOfARetriedJobJoinsTheSameTrace() throws Exception {
        String id = submit("trace-2",
                "{\"queue\":\"obs\",\"type\":\"demo.sleep\",\"maxAttempts\":2,\"payload\":{\"ms\":1,\"failRate\":1.0}}", null);
        awaitState(id, "DEAD_LETTER");

        await().atMost(Duration.ofSeconds(10)).until(() -> executions(id).size() == 2);
        List<SpanData> executions = executions(id);
        assertThat(executions).extracting(SpanData::getTraceId).containsOnly(executions.getFirst().getTraceId());
        assertThat(executions).extracting(s -> s.getAttributes().asMap().toString())
                .anySatisfy(a -> assertThat(a).contains("job.outcome=retried"))
                .anySatisfy(a -> assertThat(a).contains("job.outcome=dead_lettered"));
    }

    @Test
    void prometheusExposesSchedulerMetrics() throws Exception {
        String ok = submit("m-ok", "{\"queue\":\"obs\",\"type\":\"demo.sleep\",\"payload\":{\"ms\":5}}", null);
        String failing = submit("m-fail",
                "{\"queue\":\"obs\",\"type\":\"demo.sleep\",\"maxAttempts\":2,\"payload\":{\"ms\":1,\"failRate\":1.0}}", null);
        awaitState(ok, "COMPLETED");
        awaitState(failing, "DEAD_LETTER");
        // An orphan: claimed by a "crashed" worker on a queue nobody polls, so only the reaper touches it.
        jobs.submit(OpContext.background(), new NewJob("orphans", "demo.sleep", 0, "{}", "orphan", 5, null));
        attempts.claim(OpContext.background(), "orphans", "crashed-worker", 1, Duration.ofMillis(100));

        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            String metrics = Http.get("http://localhost:" + managementPort + "/actuator/prometheus").body();
            assertThat(metrics)
                    .containsPattern("scheduler_job_duration_seconds_bucket\\{[^}]*outcome=\"completed\"[^}]*queue=\"obs\"")
                    .containsPattern("scheduler_job_duration_seconds_count\\{[^}]*outcome=\"dead_lettered\"")
                    .containsPattern("scheduler_job_retries_total\\{cause=\"error\",job_type=\"demo.sleep\",queue=\"obs\"\\} 1\\.0")
                    .containsPattern("scheduler_job_dead_lettered_total\\{queue=\"obs\",reason=\"MAX_ATTEMPTS\"\\} 1\\.0")
                    .containsPattern("scheduler_lease_expirations_total\\{outcome=\"requeued\"\\} [1-9]")
                    .containsPattern("scheduler_queue_depth_jobs\\{queue=\"orphans\",state=\"RETRYING\"\\} 1\\.0")
                    .containsPattern("scheduler_queue_depth_jobs\\{queue=\"obs\",state=\"DEAD_LETTER\"\\} 1\\.0")
                    .containsPattern("scheduler_jobs_claimed_total\\{queue=\"obs\"\\} [3-9]")
                    .contains("scheduler_worker_active_jobs");
        });
    }

    private String submit(String key, String body, String traceparent) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/jobs"))
                .header("Content-Type", "application/json").header("Idempotency-Key", key).header("X-API-Key", "test-api-key")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (traceparent != null) {
            request.header("traceparent", traceparent);
        }
        HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
        Matcher m = ID.matcher(response.body());
        assertThat(m.find()).isTrue();
        return m.group(1);
    }

    private static void awaitState(String id, String state) {
        await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(50))
                .until(() -> state.equals(Sql.one("SELECT state FROM jobs WHERE id = ?::uuid", id).get("state")));
    }

    private static SpanData span(String name, String traceId) {
        return SPANS.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals(name) && s.getTraceId().equals(traceId))
                .findFirst().orElse(null);
    }

    private static List<SpanData> executions(String jobId) {
        return SPANS.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals("job.execute")
                        && jobId.equals(s.getAttributes().asMap().entrySet().stream()
                        .filter(e -> e.getKey().getKey().equals("job.id")).map(e -> String.valueOf(e.getValue()))
                        .findFirst().orElse(null)))
                .toList();
    }

    private static byte[] randomBytes(int n) {
        byte[] bytes = new byte[n];
        ThreadLocalRandom.current().nextBytes(bytes);
        bytes[0] |= 1; // never all zeros (invalid id)
        return bytes;
    }
}
