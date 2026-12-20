package com.example.scheduler.shared;

/** Thrown when an {@link OpContext} was cancelled before or during a call. */
public class OperationCancelledException extends RuntimeException {

    public OperationCancelledException(Throwable cause) {
        super("operation cancelled", cause);
    }
}
