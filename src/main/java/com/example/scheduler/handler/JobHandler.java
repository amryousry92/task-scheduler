package com.example.scheduler.handler;

/**
 * User job code. One handler per job type. Must be idempotent per effect key (ADR-002) and must
 * stop promptly when {@link JobContext#opContext()} is cancelled or its thread is interrupted.
 */
public interface JobHandler {

    String jobType();

    /**
     * Throw {@link NonRetryableException} when retrying cannot help; any other exception is retried
     * with backoff.
     */
    void handle(JobContext context) throws Exception;
}
