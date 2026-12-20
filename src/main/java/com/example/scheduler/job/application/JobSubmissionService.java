package com.example.scheduler.job.application;

import com.example.scheduler.job.domain.NewJob;
import com.example.scheduler.job.domain.SubmitResult;
import com.example.scheduler.observability.JobTracing;
import com.example.scheduler.shared.OpContext;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;

/**
 * Submits a job inside a PRODUCER span and stores that span's context with the job, so its
 * executions continue the caller's trace. The single entry point for creating jobs.
 */
public final class JobSubmissionService {

    private final JobRepository jobs;
    private final JobTracing tracing;

    public JobSubmissionService(JobRepository jobs, JobTracing tracing) {
        this.jobs = jobs;
        this.tracing = tracing;
    }

    public SubmitResult submit(OpContext ctx, NewJob job) {
        Span span = tracing.startSubmit(job.queue(), job.jobType());
        try (Scope ignored = span.makeCurrent()) {
            SubmitResult result = jobs.submit(ctx, job.withTraceContext(tracing.currentContext()));
            span.setAttribute("job.id", result.jobId().toString());
            span.setAttribute("job.created", result.created());
            return result;
        } catch (RuntimeException e) {
            JobTracing.recordFailure(span, e);
            throw e;
        } finally {
            span.end();
        }
    }
}
