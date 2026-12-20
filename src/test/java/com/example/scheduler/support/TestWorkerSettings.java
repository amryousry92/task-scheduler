package com.example.scheduler.support;

import com.example.scheduler.worker.WorkerProperties;
import java.time.Duration;
import java.util.List;

/** Fast worker settings for tests, adjustable per test. */
public final class TestWorkerSettings {

    public String queue = "jobs";
    public int concurrency = 4;
    public Duration jobTimeout = Duration.ofSeconds(30);
    public Duration leaseTtl = Duration.ofSeconds(5);
    public Duration heartbeatInterval = Duration.ofMillis(200);
    public Duration selfFenceMargin = Duration.ofSeconds(1);
    public Duration pollMin = Duration.ofMillis(20);
    public Duration pollMax = Duration.ofMillis(100);
    public Duration drainTimeout = Duration.ofSeconds(5);
    public Duration cancelGrace = Duration.ofSeconds(1);
    public int releaseCap = 3;
    public Duration callTimeout = Duration.ofSeconds(2);

    public WorkerProperties build() {
        return new WorkerProperties(true, "test-worker", List.of(new WorkerProperties.Queue(queue, concurrency, jobTimeout)),
                leaseTtl, heartbeatInterval, selfFenceMargin, pollMin, pollMax, drainTimeout, cancelGrace,
                releaseCap, callTimeout);
    }
}
