package com.example.scheduler.recovery;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param interval    pause between reaper passes
 * @param batchSize   expired leases handled per transaction
 * @param maxBatches  batches per pass, so one pass cannot run forever during a mass expiry
 * @param callTimeout deadline for each batch
 */
@ConfigurationProperties("scheduler.reaper")
public record ReaperProperties(boolean enabled, Duration interval, int batchSize, int maxBatches, Duration callTimeout) {

    public ReaperProperties {
        if (interval == null || interval.isNegative() || interval.isZero()) {
            throw new IllegalArgumentException("scheduler.reaper.interval must be positive");
        }
        if (callTimeout == null || callTimeout.isNegative() || callTimeout.isZero()) {
            throw new IllegalArgumentException("scheduler.reaper.call-timeout must be positive");
        }
        if (batchSize < 1 || maxBatches < 1) {
            throw new IllegalArgumentException("scheduler.reaper batch-size and max-batches must be >= 1");
        }
    }
}
