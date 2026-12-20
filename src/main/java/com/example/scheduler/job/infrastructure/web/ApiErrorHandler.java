package com.example.scheduler.job.infrastructure.web;

import com.example.scheduler.job.domain.IdempotencyConflictException;
import com.example.scheduler.shared.DeadlineExceededException;
import com.example.scheduler.shared.OperationCancelledException;
import com.example.scheduler.shared.jdbc.StorageException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Maps domain and storage errors to RFC 9457 problem responses. */
@RestControllerAdvice
class ApiErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiErrorHandler.class);

    @ExceptionHandler(IdempotencyConflictException.class)
    ProblemDetail conflict(IdempotencyConflictException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
        problem.setProperty("existingJobId", e.existingJobId());
        return problem;
    }

    @ExceptionHandler(PayloadTooLargeException.class)
    ProblemDetail tooLarge(PayloadTooLargeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONTENT_TOO_LARGE, e.getMessage());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail badRequest(IllegalArgumentException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(DeadlineExceededException.class)
    ProblemDetail timeout(DeadlineExceededException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.GATEWAY_TIMEOUT, "storage did not answer in time");
    }

    @ExceptionHandler({StorageException.class, OperationCancelledException.class})
    ProblemDetail unavailable(RuntimeException e) {
        // Invalid JSON payloads are rejected by Postgres; report them as the client's fault.
        if (e instanceof StorageException storage && "22P02".equals(storage.sqlState())) {
            return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "payload is not valid JSON");
        }
        log.warn("Request failed on storage", e);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "storage unavailable");
    }
}
