package com.example.scheduler.handler.demo;

import com.example.scheduler.handler.JobContext;
import com.example.scheduler.handler.JobHandler;
import java.util.concurrent.ThreadLocalRandom;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Demo/load-test handler: sleeps {@code ms} milliseconds and fails with probability {@code failRate}.
 * Registered only when {@code scheduler.demo-handlers.enabled=true}.
 */
public final class SleepHandler implements JobHandler {

    public static final String TYPE = "demo.sleep";
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @Override
    public String jobType() {
        return TYPE;
    }

    @Override
    public void handle(JobContext context) throws InterruptedException {
        JsonNode payload = MAPPER.readTree(context.payloadJson());
        long millis = payload.path("ms").asLong(100);
        double failRate = payload.path("failRate").asDouble(0.0);
        Thread.sleep(millis);
        if (ThreadLocalRandom.current().nextDouble() < failRate) {
            throw new IllegalStateException("simulated failure (failRate=" + failRate + ")");
        }
    }
}
