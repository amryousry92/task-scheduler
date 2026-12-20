package com.example.scheduler.worker;

import java.time.Duration;

/** The handler ran past its queue's job timeout. Retryable. */
public class JobTimeoutException extends RuntimeException {

    // No cause attached on purpose: ErrorInfo reports the root cause, which would be the InterruptedException.
    public JobTimeoutException(Duration timeout, String interruptedIn) {
        super("job exceeded its timeout of %s (stopped in %s)".formatted(timeout, interruptedIn));
    }
}
