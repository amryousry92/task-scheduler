package com.example.scheduler;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("scheduler")
public record SchedulerProperties(Retry retry, Storage storage, Metrics metrics, Api api) {

    public record Retry(int maxAttempts, Duration baseDelay, Duration maxDelay) {
    }

    /** @param defaultQueryTimeout upper bound for any statement; OpContext deadlines can only shorten it */
    public record Storage(Duration defaultQueryTimeout) {
    }

    /**
     * @param queueDepthEnabled  whether this instance samples queue depth (enable on one instance)
     * @param queueDepthInterval how often queue depth is read from Postgres for the gauge
     */
    public record Metrics(boolean queueDepthEnabled, Duration queueDepthInterval) {
    }

    /**
     * @param authEnabled     require {@code X-API-Key} on /jobs
     * @param key             the accepted key; startup fails when blank while auth is enabled
     * @param maxPayloadBytes larger payloads are rejected with 413
     */
    public record Api(boolean authEnabled, String key, int maxPayloadBytes) {

        public Api {
            if (maxPayloadBytes < 2) {
                throw new IllegalArgumentException("scheduler.api.max-payload-bytes must be >= 2");
            }
        }
    }
}
