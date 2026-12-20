package com.example.scheduler.job.infrastructure.web;

import com.example.scheduler.SchedulerProperties;
import com.example.scheduler.job.application.JobRepository;
import com.example.scheduler.job.application.JobSubmissionService;
import com.example.scheduler.job.domain.Job;
import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.shared.OpContext;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

/** Minimal job API: submit (idempotent per queue and key) and read. */
@RestController
@RequestMapping("/jobs")
class JobController {

    record SubmitJobRequest(String queue, String type, JsonNode payload, Integer priority, Integer maxAttempts,
                            Instant runAt) {
    }

    record SubmitJobResponse(UUID id, boolean created) {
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

    JobController(JobSubmissionService submissions, JobRepository jobs, SchedulerProperties properties) {
        this.submissions = submissions;
        this.jobs = jobs;
        this.requestTimeout = properties.storage().defaultQueryTimeout();
    }

    @PostMapping
    ResponseEntity<SubmitJobResponse> submit(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                             @RequestBody SubmitJobRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request body is required");
        }
        String payload = request.payload() == null || request.payload().isNull() ? "{}" : request.payload().toString();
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

    @GetMapping("/{id}")
    ResponseEntity<JobView> get(@PathVariable UUID id) {
        try (OpContext ctx = OpContext.withDeadline(requestTimeout)) {
            return jobs.findById(ctx, id).map(JobView::of).map(ResponseEntity::ok)
                    .orElseGet(() -> ResponseEntity.notFound().build());
        }
    }
}
