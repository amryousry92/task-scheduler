package com.example.scheduler.shutdown;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.scheduler.support.Http;
import com.example.scheduler.support.PostgresTestSupport;
import com.example.scheduler.support.RedisTestSupport;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Runs the packaged jar as a real process and sends it a real signal, to prove SIGTERM/SIGINT reach
 * the ordered shutdown (reaper, then worker pool) and the process exits within the budget.
 * Needs {@code mvn package} first, which the Failsafe phase guarantees.
 */
class ShutdownSignalIT {

    @ParameterizedTest(name = "{0}")
    @CsvSource({"TERM, 143", "INT, 130"})
    void signalTriggersOrderedGracefulShutdown(String signal, int expectedExitCode) throws Exception {
        var postgres = PostgresTestSupport.container();
        var redis = RedisTestSupport.container();
        int port = Http.unusedPort();
        Path log = Files.createTempFile("scheduler-" + signal, ".log");
        Process process = new ProcessBuilder(List.of(
                javaExecutable(), "-jar", packagedJar().toString(),
                "--server.port=" + port,
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.data.redis.host=" + redis.getHost(),
                "--spring.data.redis.port=" + redis.getMappedPort(6379),
                "--scheduler.worker.drain-timeout=2s",
                "--scheduler.worker.cancel-grace=1s"))
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        try {
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(250))
                    .ignoreExceptions()
                    .until(() -> Http.get("http://localhost:" + port + "/readyz").statusCode() == 200);

            long signalled = System.nanoTime();
            new ProcessBuilder("kill", "-" + signal, Long.toString(process.pid())).start().waitFor();

            assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("process exited").isTrue();
            Duration shutdown = Duration.ofNanos(System.nanoTime() - signalled);
            String output = Files.readString(log);
            assertThat(process.exitValue()).as(output).isEqualTo(expectedExitCode);
            assertThat(shutdown).isLessThan(Duration.ofSeconds(15));
            assertThat(output).containsSubsequence(
                    "Worker pool started",
                    "Lease reaper stopped",
                    "Worker pool stopping",
                    "Worker pool stopped");
        } finally {
            process.destroyForcibly();
            Files.deleteIfExists(log);
        }
    }

    private static String javaExecutable() {
        return ProcessHandle.current().info().command().orElse("java");
    }

    private static Path packagedJar() throws IOException {
        try (Stream<Path> files = Files.list(Path.of("target"))) {
            return files.filter(p -> p.getFileName().toString().matches("task-scheduler-.*\\.jar"))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("run mvn package first: no jar in target/"));
        }
    }
}
