package com.example.scheduler.observability;

import com.example.scheduler.execution.domain.LeasedJob;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import java.util.HashMap;
import java.util.Map;

/**
 * Carries a trace across the queue: the submit span's context is stored with the job, and every
 * attempt starts a CONSUMER span under it, so all attempts of a job share the submitter's trace.
 */
public final class JobTracing {

    private static final String INSTRUMENTATION_SCOPE = "com.example.scheduler";
    private static final String MESSAGING_SYSTEM = "task-scheduler";

    private static final TextMapSetter<Map<String, String>> SETTER = (carrier, key, value) -> {
        if (carrier != null) {
            carrier.put(key, value);
        }
    };

    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };

    private final Tracer tracer;
    private final TextMapPropagator propagator;

    public JobTracing(OpenTelemetry openTelemetry) {
        this.tracer = openTelemetry.getTracer(INSTRUMENTATION_SCOPE);
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
    }

    public static JobTracing noop() {
        return new JobTracing(OpenTelemetry.noop());
    }

    /** PRODUCER span for a submit, child of whatever is current (for example the HTTP request). */
    public Span startSubmit(String queue, String jobType) {
        return tracer.spanBuilder("job.submit")
                .setSpanKind(SpanKind.PRODUCER)
                .setAttribute("messaging.system", MESSAGING_SYSTEM)
                .setAttribute("messaging.destination.name", queue)
                .setAttribute("job.type", jobType)
                .startSpan();
    }

    /** Propagation headers for the current context; empty when nothing is being traced. */
    public Map<String, String> currentContext() {
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(Context.current(), carrier, SETTER);
        return carrier;
    }

    /** CONSUMER span for one attempt, parented by the stored submit context (a new trace when there is none). */
    public Span startExecution(LeasedJob job) {
        Context parent = propagator.extract(Context.root(), job.traceContext(), GETTER);
        return tracer.spanBuilder("job.execute")
                .setParent(parent)
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute("messaging.system", MESSAGING_SYSTEM)
                .setAttribute("messaging.destination.name", job.queue())
                .setAttribute("job.id", job.lease().jobId().toString())
                .setAttribute("job.type", job.jobType())
                .setAttribute("job.attempt", job.attempts())
                .setAttribute("job.lease_token", job.lease().token())
                .startSpan();
    }

    public static void recordFailure(Span span, Throwable error) {
        span.recordException(error);
        span.setStatus(StatusCode.ERROR, error.getClass().getSimpleName());
    }
}
