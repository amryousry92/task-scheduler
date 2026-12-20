# Plan 003: Observability, concurrency tests, load and chaos harness

Branch: `feature/observability-and-load-tests`

## Goal

1. OpenTelemetry tracing from HTTP submit to every execution attempt, with the trace context stored
   with the job. Prometheus metrics: queue depth, job duration histogram, retries, lease expirations.
2. Testcontainers tests proving concurrency safety: 10 workers × 500 jobs with zero duplicate
   executions, and recovery after a real worker crash mid-job.
3. `docker-compose.yml` (app, workers, Postgres, Redis, Prometheus, Grafana, Jaeger) and a `Makefile`
   with `test`, `bench` (k6), `lint`, plus `chaos`.

## Decisions (confirmed)

| Topic | Decision |
|---|---|
| Trace context storage | New nullable `jobs.trace_context jsonb` column (propagation headers such as `traceparent`). The payload and idempotency comparison are untouched. |
| Submit API | Minimal REST API: `POST /jobs` (`Idempotency-Key` header; 201 new, 200 existing, 409 conflict, 400 invalid) and `GET /jobs/{id}`. Plus a `demo.sleep` handler, off unless `scheduler.demo-handlers.enabled=true`, so compose and k6 have work to run. |
| Lint | Checkstyle 14.4.0 via `maven-checkstyle-plugin` 3.6.0, bound to `validate` (so CI's `mvn verify` lints too), plus `docker compose config`. |
| Trace backend | Jaeger (OTLP in, UI on :16686) in compose. |

Defaults chosen without asking:
- Tracing uses Spring Boot 4's OpenTelemetry starter and its `OpenTelemetry` bean. Each attempt is a `CONSUMER` span whose parent is the
  `PRODUCER` submit span, so all attempts of a job share one trace. OTLP export happens only when an
  endpoint is configured. OTLP metric push is off, because metrics are scraped by Prometheus.
- Queue depth is sampled from Postgres every 15 s by a background thread, not on each scrape.
- Lease-expiration metrics have no queue tag, because the reaper result is per batch, not per queue.

## Phases

### Phase 1: Trace context in storage
- `V2__job_trace_context.sql` + `U2__job_trace_context.sql`; `NewJob.traceContext`, `LeasedJob.traceContext`.
- `MigrationRollbackIT` runs U2 then U1. New repository tests: the context round-trips; a missing context stays null.
- Verify: `mvn -q verify -Dtest=skip -Dsurefire.failIfNoSpecifiedTests=false -Dit.test='MigrationRollbackIT,JdbcJobRepositoryIT,JdbcLeaseRepositoryIT'` → passes.

### Phase 2: Tracing and metrics
- `observability/JobTracing`, `SchedulerMetrics`, `QueueDepthSampler`; instrument `JobExecutor`, `HeartbeatService`,
  `QueueRunner`, `LeaseReaper`; `job/application/JobSubmissionService` (PRODUCER span + context injection).
- Verify: `mvn -q test` → pass, and the existing ITs still pass.

### Phase 3: REST API and demo handler
- `job/infrastructure/web/JobController` + error mapping; `handler/demo/SleepHandler`.
- `JobControllerIT`: 201/200/409/400/404.

### Phase 4: Tests from goal 2 and observability proof
- `ConcurrencySafetyIT`: 10 `WorkerPool`s × 500 jobs; every job executed exactly once; 500 COMPLETED
  attempts; no other outcomes; work spread across workers.
- `WorkerCrashRecoveryIT`: packaged jar runs a 60 s `demo.sleep` job, gets SIGKILLed mid-job; an in-test
  reaper + worker recover it; attempts = `LEASE_EXPIRED/<victim>`, `COMPLETED/<rescuer>`.
- `ObservabilityIT`: client `traceparent` → HTTP span → submit span → execute span, all one trace;
  `/actuator/prometheus` exposes `scheduler_job_duration_seconds_bucket`, `scheduler_job_retries_total`,
  `scheduler_queue_depth` and `scheduler_lease_expirations_total`.
- Verify: `mvn -q clean verify` → all pass.

### Phase 5: Lint, compose, bench, chaos
- `checkstyle.xml`, pom plugin; `Dockerfile`; `docker-compose.yml`; `ops/prometheus.yml`; Grafana provisioning
  plus a dashboard; `bench/submit.js` (k6); `chaos/run.sh`; `Makefile`.
- Verify: `make lint` → exit 0; `make bench` → k6 thresholds pass and all submitted jobs complete;
  `make chaos` → workers SIGKILLed during load, every job COMPLETED exactly once, `LEASE_EXPIRED` > 0.

### Phase 6: Docs
- README (run, observe, bench, chaos), architecture/ADR touch-ups, this plan.
- Final: `mvn -q clean verify` → exit 0; `git status --porcelain` → only files from this plan.

### Addendum: README rewrite
- README rewritten: problem, guarantees, Mermaid architecture diagram, ADR table, benchmark table with
  placeholders, quickstart (`make demo`), known limitations, 100× scale changes.
- `make bench` now also prints pickup latency p50/p95/p99 (submit → first claim), end-to-end p99 and
  peak CPU and memory per container (sampled with `docker stats` during the load).
- `make demo` (`bench/demo.sh`): start the stack and submit five succeeding jobs and one that dead-letters.
