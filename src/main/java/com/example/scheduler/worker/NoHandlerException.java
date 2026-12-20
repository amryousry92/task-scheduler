package com.example.scheduler.worker;

/** No handler is registered for the job type on this worker. Retryable, so rolling deploys can catch up. */
public class NoHandlerException extends RuntimeException {

    public NoHandlerException(String jobType) {
        super("no handler registered for job type '%s'".formatted(jobType));
    }
}
