package com.example.scheduler.shutdown;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.scheduler.support.AppProcess;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Runs the packaged jar as a real process and sends it a real signal, to prove SIGTERM/SIGINT reach
 * the ordered shutdown (reaper, then worker pool) and the process exits within the budget.
 */
class ShutdownSignalIT {

    @ParameterizedTest(name = "{0}")
    @CsvSource({"TERM, 143", "INT, 130"})
    void signalTriggersOrderedGracefulShutdown(String signal, int expectedExitCode) throws Exception {
        try (var app = AppProcess.start("--scheduler.worker.drain-timeout=2s", "--scheduler.worker.cancel-grace=1s")) {
            long signalled = System.nanoTime();
            app.signal(signal);

            assertThat(app.process().waitFor(30, TimeUnit.SECONDS)).as("process exited").isTrue();
            Duration shutdown = Duration.ofNanos(System.nanoTime() - signalled);
            String output = app.output();
            assertThat(app.process().exitValue()).as(output).isEqualTo(expectedExitCode);
            assertThat(shutdown).isLessThan(Duration.ofSeconds(15));
            assertThat(output).containsSubsequence(
                    "Worker pool started", "Lease reaper stopped", "Worker pool stopping", "Worker pool stopped");
        }
    }
}
