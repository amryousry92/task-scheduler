package com.example.scheduler;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("scheduler")
public record SchedulerProperties(Retry retry, Storage storage, Metrics metrics) {

    public record Retry(int maxAttempts, Duration baseDelay, Duration maxDelay) {
    }

    /** @param defaultQueryTimeout upper bound for any statement; OpContext deadlines can only shorten it */
    public record Storage(Duration defaultQueryTimeout) {
    }

    /** @param queueDepthInterval how often queue depth is read from Postgres for the gauge */
    public record Metrics(Duration queueDepthInterval) {
    }
}
