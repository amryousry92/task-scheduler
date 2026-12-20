package com.example.scheduler.recovery;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param finishedAfter COMPLETED/CANCELLED jobs older than this are deleted with their history.
 *                      Also how long an idempotency key keeps blocking a duplicate submit.
 */
@ConfigurationProperties("scheduler.retention")
public record RetentionProperties(boolean enabled, Duration finishedAfter, Duration interval, int batchSize,
                                  int maxBatches) {

    public RetentionProperties {
        for (Duration d : new Duration[] {finishedAfter, interval}) {
            if (d == null || d.isNegative() || d.isZero()) {
                throw new IllegalArgumentException("scheduler.retention durations must be positive");
            }
        }
        if (batchSize < 1 || maxBatches < 1) {
            throw new IllegalArgumentException("scheduler.retention batch-size and max-batches must be >= 1");
        }
    }
}
