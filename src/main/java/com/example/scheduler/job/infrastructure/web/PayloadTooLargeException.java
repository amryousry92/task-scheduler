package com.example.scheduler.job.infrastructure.web;

class PayloadTooLargeException extends RuntimeException {

    PayloadTooLargeException(int bytes, int max) {
        super("payload is %d bytes; the limit is %d".formatted(bytes, max));
    }
}
