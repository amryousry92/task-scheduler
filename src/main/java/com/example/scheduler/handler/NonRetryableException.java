package com.example.scheduler.handler;

/** Thrown by a handler when retrying cannot help. The job goes straight to dead letter. */
public class NonRetryableException extends RuntimeException {

    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
