package com.example.scheduler.job.infrastructure.web;

import com.example.scheduler.SchedulerProperties;
import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.application.JobSubmissionService;
import com.example.scheduler.job.domain.CancelOutcome;
import com.example.scheduler.job.domain.Job;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.ReplayOutcome;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.shared.OpContext;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

/** Job API: submit (idempotent per queue and key), read, cancel, replay a dead-lettered job. */
@RestController
@RequestMapping("/jobs")
class JobController {

    record SubmitJobRequest(String queue, String type, JsonNode payload, Integer priority, Integer maxAttempts,
                            Instant runAt) {
    }

    record SubmitJobResponse(UUID id, boolean created) {
    }

    record StateChangeResponse(UUID id, String state, boolean cancelRequested) {
    }

    record JobView(UUID id, String queue, String type, String state, int attempts, int maxAttempts, Instant runAt,
                   String lastOutcome, String lastErrorType, String lastErrorMessage, String deadReason,
                   Instant createdAt, Instant updatedAt) {

        static JobView of(Job job) {
            return new JobView(job.id(), job.queue(), job.jobType(), job.state().name(), job.attempts(),
                    job.maxAttempts(), job.runAt(), job.lastOutcome(), job.lastErrorType(), job.lastErrorMessage(),
                    job.deadReason() == null ? null : job.deadReason().name(), job.createdAt(), job.updatedAt());
        }
    }

    private final JobSubmissionService submissions;
    private final JobRepository jobs;
    private final Duration requestTimeout;
    private final int maxPayloadBytes;

    JobController(JobSubmissionService submissions, JobRepository jobs, SchedulerProperties properties) {
        this.submissions = submissions;
        this.jobs = jobs;
        this.requestTimeout = properties.storage().defaultQueryTimeout();
        this.maxPayloadBytes = properties.api().maxPayloadBytes();
    }

    @PostMapping
    ResponseEntity<SubmitJobResponse> submit(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                             @RequestBody SubmitJobRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request body is required");
        }
        String payload = request.payload() == null || request.payload().isNull() ? "{}" : request.payload().toString();
        int payloadBytes = payload.getBytes(StandardCharsets.UTF_8).length;
        if (payloadBytes > maxPayloadBytes) {
            throw new PayloadTooLargeException(payloadBytes, maxPayloadBytes);
        }
        var job = new NewJob(request.queue(), request.type(), request.priority() == null ? 0 : request.priority(),
                payload, idempotencyKey, request.maxAttempts(), request.runAt());
        SubmitResult result;
        try (OpContext ctx = OpContext.withDeadline(requestTimeout)) {
            result = submissions.submit(ctx, job);
        }
        var body = new SubmitJobResponse(result.jobId(), result.created());
        return result.created()
                ? ResponseEntity.created(URI.create("/jobs/" + result.jobId())).body(body)
                : ResponseEntity.status(HttpStatus.OK).body(body);
    }

    @PostMapping("/{id}/cancel")
    ResponseEntity<?> cancel(@PathVariable UUID id) {
        CancelOutcome outcome;
        try (OpContext ctx = OpContext.withDeadline(requestTimeout)) {
            outcome = jobs.cancel(ctx, id);
        }
        return switch (outcome) {
            case CANCELLED -> ResponseEntity.ok(new StateChangeResponse(id, "CANCELLED", false));
            case CANCEL_REQUESTED -> ResponseEntity.accepted().body(new StateChangeResponse(id, "RUNNING", true));
            case NOT_CANCELLABLE -> problem(HttpStatus.CONFLICT, "job " + id + " has already finished");
            case NOT_FOUND -> ResponseEntity.notFound().build();
        };
    }

    @PostMapping("/{id}/replay")
    ResponseEntity<?> replay(@PathVariable UUID id) {
        ReplayOutcome outcome;
        try (OpContext ctx = OpContext.withDeadline(requestTimeout)) {
            outcome = jobs.replay(ctx, id);
        }
        return switch (outcome) {
            case REPLAYED -> ResponseEntity.ok(new StateChangeResponse(id, "PENDING", false));
            case NOT_DEAD_LETTERED -> problem(HttpStatus.CONFLICT, "only DEAD_LETTER jobs can be replayed");
            case NOT_FOUND -> ResponseEntity.notFound().build();
        };
    }

    private static ResponseEntity<ProblemDetail> problem(HttpStatus status, String detail) {
        return ResponseEntity.status(status).body(ProblemDetail.forStatusAndDetail(status, detail));
    }

    @GetMapping("/{id}")
    ResponseEntity<JobView> get(@PathVariable UUID id) {
        try (OpContext ctx = OpContext.withDeadline(requestTimeout)) {
            return jobs.findById(ctx, id).map(JobView::of).map(ResponseEntity::ok)
                    .orElseGet(() -> ResponseEntity.notFound().build());
        }
    }
}
