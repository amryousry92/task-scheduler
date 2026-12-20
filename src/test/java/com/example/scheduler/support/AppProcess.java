package com.example.scheduler.support;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/** The packaged jar running as a separate OS process against the test containers. */
public final class AppProcess implements AutoCloseable {

    public static final String API_KEY = "test-api-key";

    private final Process process;
    private final Path log;
    private final int port;

    private AppProcess(Process process, Path log, int port) {
        this.process = process;
        this.log = log;
        this.port = port;
    }

    /** Starts the jar and waits until {@code /readyz} answers 200. */
    public static AppProcess start(String... extraArgs) throws IOException {
        var postgres = PostgresTestSupport.container();
        var redis = RedisTestSupport.container();
        int port = Http.unusedPort();
        Path log = Files.createTempFile("scheduler-app", ".log");
        List<String> command = new ArrayList<>(List.of(
                javaExecutable(), "-jar", packagedJar().toString(),
                "--server.port=" + port,
                "--management.server.port=" + Http.unusedPort(),
                "--scheduler.api.key=" + API_KEY,
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.data.redis.host=" + redis.getHost(),
                "--spring.data.redis.port=" + redis.getMappedPort(6379)));
        command.addAll(List.of(extraArgs));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        var app = new AppProcess(process, log, port);
        try {
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(250)).ignoreExceptions()
                    .until(() -> {
                        if (!process.isAlive()) {
                            throw new IllegalStateException("app exited early:\n" + app.output());
                        }
                        return Http.get(app.url("/readyz")).statusCode() == 200;
                    });
        } catch (RuntimeException e) {
            app.close();
            throw e;
        }
        return app;
    }

    public String url(String path) {
        return "http://localhost:" + port + path;
    }

    public Process process() {
        return process;
    }

    public String output() {
        try {
            return Files.readString(log);
        } catch (IOException e) {
            return "<log unreadable: " + e.getMessage() + ">";
        }
    }

    /** Sends a signal by name (TERM, INT, KILL) with the OS {@code kill} command. */
    public void signal(String name) throws IOException, InterruptedException {
        new ProcessBuilder("kill", "-" + name, Long.toString(process.pid())).start().waitFor();
    }

    @Override
    public void close() throws IOException {
        process.destroyForcibly();
        Files.deleteIfExists(log);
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
