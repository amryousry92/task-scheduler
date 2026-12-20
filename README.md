# task-scheduler

A distributed task scheduler and worker engine on **PostgreSQL**. Java 25 (virtual threads),
Spring Boot 4.1, plain JDBC (no ORM).

## Problem

Background jobs (emails, payments, exports) have to survive crashed workers, network partitions,
rolling deploys and client retries without being lost or applied twice. Most job runners leave those
gaps to whoever writes the handler. This project closes them in the engine, using one ACID store as
the single source of truth for every job, lease and attempt.

## Guarantees

| Property | Guarantee | Mechanism |
|---|---|---|
| No lost jobs | A job reaches a terminal state even if its worker dies mid-run | Time-bound leases; a reaper re-queues expired ones |
| Execution | **At-least-once** | Lease expiry re-runs work whose outcome was never recorded |
| Outcome | Recorded **once per job**; a stale worker cannot overwrite a newer owner | Fencing token checked on every write after the claim |
| No double claims | Two workers never hold the same lease | `FOR UPDATE SKIP LOCKED` in a single claim statement |
| Side effects | Effectively-once for handlers that use the stable `effectKey` | Idempotency keys stable across attempts ([ADR-002](docs/adr/ADR-002-idempotency-at-least-once.md)) |
| Submission | Idempotent per `(queue, Idempotency-Key)`; same key with a different payload → 409 | Unique constraint + `jsonb` comparison |
| Failure history | Every attempt is stored with outcome and error; failed jobs stay as `DEAD_LETTER` with a reason | `job_attempts`, `dead_letter_entries` |
| Backpressure | A worker never holds more leases than it has slots to run them | Slots reserved before the claim, claim size = free slots |
| Shutdown | SIGTERM/SIGINT: stop claiming, drain, release the rest without using up an attempt | Ordered `SmartLifecycle` |
| Ordering | **None.** Priority and `run_at` are hints | — |

Proven by Testcontainers tests:
- 10 workers × 500 jobs with zero duplicate executions.
- SIGKILL of a real worker process mid-job, then recovery by another worker.
- Real SIGTERM/SIGINT handling.
- A chaos run (`make chaos`) that SIGKILLs workers under load.

## Architecture

```mermaid
flowchart LR
    client([Client / k6]) -->|"POST /jobs<br/>Idempotency-Key, traceparent"| api

    subgraph inst["Scheduler instance (× N, identical)"]
        api[REST API]
        pool["Worker pool<br/>per-queue slot limit<br/>virtual threads"]
        hb[Heartbeat thread]
        reaper[Lease reaper]
    end

    pg[("PostgreSQL<br/>jobs · job_attempts<br/>dead_letter_entries")]
    redis[(Redis)]

    api -->|"INSERT … ON CONFLICT"| pg
    pool -->|"claim: UPDATE … FOR UPDATE SKIP LOCKED<br/>complete / retry / dead-letter (token-checked)"| pg
    hb -->|"renew all held leases<br/>(one statement)"| pg
    reaper -->|"expired lease → RETRYING / DEAD_LETTER"| pg
    inst -.->|readiness check| redis

    inst -.->|/actuator/prometheus| prom[Prometheus] --> grafana[Grafana]
    inst -.->|OTLP traces| jaeger[Jaeger]
```

Job lifecycle: `PENDING → RUNNING → COMPLETED`. A failed attempt goes to `RETRYING` (exponential
backoff with full jitter) or to `DEAD_LETTER` (non-retryable, attempts exhausted, or release cap).
Each job's trace runs from the HTTP request through `job.submit` to every `job.execute` attempt.

| ADR | Decision |
|---|---|
| [ADR-001](docs/adr/ADR-001-lease-acquisition-postgres-skip-locked.md) | Leases in PostgreSQL with `SKIP LOCKED` and fencing tokens, not Redis Streams |
| [ADR-002](docs/adr/ADR-002-idempotency-at-least-once.md) | Idempotent submission, token-checked outcomes, stable effect keys |
| [ADR-003](docs/adr/ADR-003-backpressure-concurrency-shutdown.md) | Slot limits, backpressure, graceful shutdown budget |
| [ADR-004](docs/adr/ADR-004-failure-recording-dead-letter-retention.md) | Failure recording and dead-letter retention |
| [ADR-005](docs/adr/ADR-005-cron-scheduling-db-scheduler.md) | Cron-triggered redrive of dead jobs with db-scheduler (designed, not built) |

More detail: [architecture](docs/architecture.md) (data model, sequence diagram, failure modes) and
[implementation plans](docs/plans/).

## Quickstart

Requires Docker, JDK 25 and Maven (k6 for `make bench`).

```bash
make demo
```

This builds the jar and image and starts the API, two extra workers, Postgres, Redis, Prometheus,
Grafana and Jaeger. It waits until they're healthy, then submits six demo jobs: five succeed, and one
always fails, retries and ends in dead letter.

| | |
|---|---|
| Submit | `curl -X POST localhost:8080/jobs -H 'Idempotency-Key: k1' -H 'Content-Type: application/json' -d '{"queue":"default","type":"demo.sleep","payload":{"ms":200}}'` |
| Status | `curl localhost:8080/jobs/<id>` |
| Grafana | http://localhost:3000, dashboard "Task scheduler" |
| Jaeger | http://localhost:16686, service `task-scheduler` |
| Health | `/healthz` (liveness), `/readyz` (Postgres + Redis) |

`make down` stops everything and deletes the data. To use compose directly, build the jar first:
`mvn -DskipTests package && docker compose up --build`.

| Target | |
|---|---|
| `make test` | Checkstyle, unit and integration tests (Testcontainers) |
| `make lint` | Checkstyle, compose validation, shellcheck if installed |
| `make bench` | k6 load at `RATE`/s for `DURATION` (with `JOB_MS` per job); prints the numbers for the table below |
| `make chaos` | Load while SIGKILLing workers; passes only if every job completed exactly once |

Job code implements `com.example.scheduler.handler.JobHandler` as a Spring bean. Queues, slot limits and
timeouts live under `scheduler.worker` in `application.yml`.

## Benchmarks

Fill in from the "Results" block printed by `make bench`. Pickup latency = submit → first claim.

| Setup | Throughput (jobs/s) | Pickup p50 / p95 / p99 (ms) | End-to-end p50 / p95 / p99 (ms) | Peak CPU (app / worker / Postgres) | Peak memory (app / worker / Postgres) |
|---|---|---|---|---|---|
| `<machine>`, 1 app + `<n>` workers, `RATE=<r>`, `JOB_MS=<ms>` | `<…>` | `<…> / <…> / <…>` | `<…> / <…> / <…>` | `<…>% / <…>% / <…>%` | `<…> / <…> / <…> MiB` |

Chaos (`make chaos`): `<submitted>` jobs, `<kills>` SIGKILLs, `<expired>` leases expired and
recovered, `<rerun>` jobs re-run, **0 duplicate completions**.

- `RATE` is the offered load. When the workers keep up with it, throughput equals `RATE`; to find the
  ceiling, raise `RATE` until throughput falls behind.
- CPU is a percentage of one core, from `docker stats` sampled every 2 s.

## Observability

- **Traces:** Spring Boot's OpenTelemetry starter. Spans are exported over OTLP only when
  `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` is set (compose points it at Jaeger).
  The trace context is stored in `jobs.trace_context`, so every attempt joins the submitter's trace.
- **Metrics** (`/actuator/prometheus`):
  - `scheduler_queue_depth_jobs{queue,state}`
  - `scheduler_job_duration_seconds{queue,job_type,outcome}` (histogram)
  - `scheduler_job_retries_total{cause}`, `scheduler_job_dead_lettered_total{reason}`
  - `scheduler_lease_expirations_total{outcome}`, `scheduler_lease_lost_total{reason}`
  - `scheduler_jobs_claimed_total`, `scheduler_worker_active_jobs`

  Every instance reports the same queue depth, so aggregate it with `max`.

## Known limitations

- **Redis is barely used yet.** It only backs the readiness check. Workers find new jobs by polling: they poll again
  at once while there is work, and after an empty poll wait 100 ms, doubling up to 5 s. Pickup latency
  after an idle period can therefore reach that backoff.
- **Designed but not built:**
  - the transactional outbox and `job_effects` ledger (ADR-002)
  - the cron redrive job (ADR-005)
  - the job cancel API (`cancel_requested` is stored but not acted on)
  - Redis wake-up hints and downstream rate limits (ADR-003)
- **Exactly-once side effects are the handler's job.** The engine provides `effectKey`, and the target
  system must honour it.
- **One Postgres primary.** Every claim, heartbeat and outcome is a write on one row. Finished jobs are
  never archived, so `jobs` and `job_attempts` grow without bound.
- **Queue depth** is a `GROUP BY` over unfinished jobs, run every 15 s by every instance.
- **No authentication, quotas or per-tenant fairness** on the API. No strict ordering.
- **Lease expirations aren't tagged by queue** in metrics (the reaper works in batches across queues).
- **Benchmark numbers come from a single machine** running all containers. They show behaviour, not
  capacity.

## What changes at 100× scale

1. **Keep the hot table small.** Move finished jobs out on completion, and partition history by time:
   - drop old partitions instead of deleting rows
   - put `job_attempts` on its own retention schedule

   Claim and reaper indexes then stay sized to in-flight work.
2. **Stop polling.** Use Postgres `LISTEN/NOTIFY` or Redis wake-up hints after commit, with polling as the fallback.
3. **Batch more per round trip.**
   - Bigger claims per poll.
   - Write outcomes in batches (one statement for N completions), the way heartbeats already work.
   - Put PgBouncer (transaction mode) in front of Postgres for connection counts.
4. **Shard by queue.** Spread queues across several Postgres clusters, with a routing layer that uses the queue as the shard key.
   Beyond that, move dispatch to a log-based broker (Kafka / Redis Streams) and keep Postgres for job state and idempotency.
5. **Fairness and backpressure per tenant.** Add per-tenant slots and token buckets, admission
   control at submit, and worker autoscaling driven by `scheduler_queue_depth_jobs`.
6. **Cheaper observability.**
   - Keep counters for queue depth instead of `GROUP BY` scans, sampled by one leader instead of every instance.
   - Use tail-based trace sampling instead of 100 %.
   - Tag expirations with their queue.
7. **Operational surface.** Add auth on the API, a cancel endpoint, and the redrive job with its guardrails (ADR-005).
