package com.example.scheduler.shared;

/** Thrown when an {@link OpContext} deadline passed before or during a call. */
public class DeadlineExceededException extends RuntimeException {

    public DeadlineExceededException(Throwable cause) {
        super("deadline exceeded", cause);
    }
}
