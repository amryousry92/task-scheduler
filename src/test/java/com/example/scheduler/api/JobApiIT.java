package com.example.scheduler.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.RedisTestSupport;
import com.example.scheduler.support.Sql;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"scheduler.worker.enabled=false", "scheduler.reaper.enabled=false"})
@DirtiesContext
class JobApiIT {

    private static final Pattern ID = Pattern.compile("\"id\":\"([0-9a-f-]{36})\"");
    private final HttpClient client = HttpClient.newHttpClient();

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

    @BeforeEach
    void clean() {
        PostgresTestSupport.truncateAll();
    }

    @Test
    void submitCreatesJobAndRepeatReturnsTheSameJob() throws Exception {
        var first = post("key-1", "{\"queue\":\"emails\",\"type\":\"send\",\"payload\":{\"to\":\"a@b.c\"}}");
        assertThat(first.statusCode()).isEqualTo(201);
        String id = id(first.body());
        assertThat(first.headers().firstValue("Location")).hasValue("/jobs/" + id);
        assertThat(first.body()).contains("\"created\":true");

        var repeat = post("key-1", "{\"payload\":{\"to\":\"a@b.c\"},\"type\":\"send\",\"queue\":\"emails\"}");
        assertThat(repeat.statusCode()).isEqualTo(200);
        assertThat(id(repeat.body())).isEqualTo(id);
        assertThat(repeat.body()).contains("\"created\":false");

        var job = get("/jobs/" + id);
        assertThat(job.statusCode()).isEqualTo(200);
        assertThat(job.body()).contains("\"state\":\"PENDING\"").contains("\"queue\":\"emails\"").contains("\"maxAttempts\":5");
    }

    @Test
    void sameKeyDifferentPayloadIsConflict() throws Exception {
        String id = id(post("key-1", "{\"queue\":\"q\",\"type\":\"t\",\"payload\":{\"n\":1}}").body());
        var conflict = post("key-1", "{\"queue\":\"q\",\"type\":\"t\",\"payload\":{\"n\":2}}");
        assertThat(conflict.statusCode()).isEqualTo(409);
        assertThat(conflict.body()).contains("\"existingJobId\":\"" + id + "\"");
    }

    @Test
    void invalidRequestsAreRejected() throws Exception {
        assertThat(post(null, "{\"queue\":\"q\",\"type\":\"t\"}").statusCode()).isEqualTo(400);
        assertThat(post("k", "{\"type\":\"t\"}").statusCode()).isEqualTo(400);
        assertThat(post("k", "{\"queue\":\"q\",\"type\":\"t\",\"maxAttempts\":0}").statusCode()).isEqualTo(400);
        assertThat(post("k", "not json").statusCode()).isEqualTo(400);
    }

    @Test
    void unknownJobIs404() throws Exception {
        assertThat(get("/jobs/" + UUID.randomUUID()).statusCode()).isEqualTo(404);
    }

    @Test
    void missingOrWrongApiKeyIs401() throws Exception {
        var noKey = client.send(HttpRequest.newBuilder(URI.create(base() + "/jobs/" + UUID.randomUUID())).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(noKey.statusCode()).isEqualTo(401);
        var wrongKey = client.send(HttpRequest.newBuilder(URI.create(base() + "/jobs/" + UUID.randomUUID()))
                .header("X-API-Key", "test-api-kez").build(), HttpResponse.BodyHandlers.ofString());
        assertThat(wrongKey.statusCode()).isEqualTo(401);
    }

    @Test
    void oversizedPayloadIs413() throws Exception {
        String big = "x".repeat(70_000);
        var response = post("big", "{\"queue\":\"q\",\"type\":\"t\",\"payload\":{\"blob\":\"" + big + "\"}}");
        assertThat(response.statusCode()).isEqualTo(413);
        assertThat(Sql.count("SELECT count(*) FROM jobs")).isZero();
    }

    @Test
    void cancellingAQueuedJobCancelsItAndFinishedJobsAreConflicts() throws Exception {
        String id = id(post("c1", "{\"queue\":\"q\",\"type\":\"t\"}").body());

        var cancelled = postEmpty("/jobs/" + id + "/cancel");
        assertThat(cancelled.statusCode()).isEqualTo(200);
        assertThat(cancelled.body()).contains("\"state\":\"CANCELLED\"");
        assertThat(get("/jobs/" + id).body()).contains("\"state\":\"CANCELLED\"");

        assertThat(postEmpty("/jobs/" + id + "/cancel").statusCode()).isEqualTo(409);
        assertThat(postEmpty("/jobs/" + UUID.randomUUID() + "/cancel").statusCode()).isEqualTo(404);
    }

    @Test
    void cancellingARunningJobFlagsIt() throws Exception {
        String id = id(post("c2", "{\"queue\":\"q\",\"type\":\"t\"}").body());
        Sql.update("UPDATE jobs SET state = 'RUNNING', lease_owner = 'w', lease_token = 1, attempts = 1, "
                + "lease_acquired_at = now(), lease_expires_at = now() + interval '1 minute' WHERE id = ?::uuid", id);

        var response = postEmpty("/jobs/" + id + "/cancel");

        assertThat(response.statusCode()).isEqualTo(202);
        assertThat(response.body()).contains("\"cancelRequested\":true");
        assertThat(Sql.one("SELECT state, cancel_requested FROM jobs WHERE id = ?::uuid", id))
                .containsEntry("state", "RUNNING").containsEntry("cancel_requested", true);
    }

    @Test
    void replayMovesDeadLetteredJobBackToPending() throws Exception {
        String id = id(post("r1", "{\"queue\":\"q\",\"type\":\"t\"}").body());
        assertThat(postEmpty("/jobs/" + id + "/replay").statusCode()).as("not dead-lettered yet").isEqualTo(409);
        Sql.update("UPDATE jobs SET state = 'DEAD_LETTER', attempts = 5, dead_reason = 'MAX_ATTEMPTS', dead_at = now() "
                + "WHERE id = ?::uuid", id);
        Sql.update("INSERT INTO dead_letter_entries (job_id, queue, reason, attempts, lease_token) "
                + "VALUES (?::uuid, 'q', 'MAX_ATTEMPTS', 5, 5)", id);

        var response = postEmpty("/jobs/" + id + "/replay");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(Sql.one("SELECT state, attempts, redrive_count, dead_reason FROM jobs WHERE id = ?::uuid", id))
                .containsEntry("state", "PENDING").containsEntry("attempts", 0).containsEntry("redrive_count", 1)
                .containsEntry("dead_reason", null);
        assertThat(Sql.count("SELECT count(*) FROM dead_letter_entries WHERE job_id = ?::uuid AND redriven_at IS NOT NULL", id))
                .isEqualTo(1);
        assertThat(postEmpty("/jobs/" + UUID.randomUUID() + "/replay").statusCode()).isEqualTo(404);
    }

    private String base() {
        return "http://localhost:" + port;
    }

    private HttpResponse<String> postEmpty(String path) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create(base() + path)).header("X-API-Key", "test-api-key")
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String key, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/jobs"))
                .header("Content-Type", "application/json")
                .header("X-API-Key", "test-api-key")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("X-API-Key", "test-api-key").build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String id(String body) {
        Matcher m = ID.matcher(body);
        assertThat(m.find()).as(body).isTrue();
        return m.group(1);
    }
}
