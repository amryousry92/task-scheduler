package com.example.scheduler.handler;

import com.example.scheduler.shared.OpContext;
import java.util.UUID;

/**
 * What a handler gets for one attempt.
 *
 * @param attempt     1-based, includes this attempt
 * @param opContext   cancelled on job timeout, lost lease or shutdown; pass it to every outgoing call
 */
public record JobContext(
        UUID jobId,
        String queue,
        String jobType,
        String payloadJson,
        int attempt,
        int maxAttempts,
        OpContext opContext) {

    /** Idempotency key for an external side effect, stable across attempts (ADR-002). */
    public String effectKey(String effectName) {
        return jobId + ":" + effectName;
    }

    public boolean isCancelled() {
        return opContext.isDone();
    }
}
