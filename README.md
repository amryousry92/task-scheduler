# task-scheduler

Fault-tolerant distributed task scheduler and worker engine in Java 25 (virtual threads),
Spring Boot 4.1 and PostgreSQL, with Redis for wake-up hints and rate limiting and db-scheduler for cron triggers.
Lease-based locking, heartbeat recovery and idempotent execution. OpenTelemetry tracing
and k6 benchmarks are planned.

Status: storage layer, state machine, worker pool, lease reaper, graceful shutdown and health endpoints
implemented (plans 001 and 002). Redis wake-up hints, rate limiting, outbox and the cron redrive job are not yet.

- [Architecture, layout, data model, sequence diagram](docs/architecture.md)
- [ADR-001: Lease acquisition with `FOR UPDATE SKIP LOCKED`](docs/adr/ADR-001-lease-acquisition-postgres-skip-locked.md)
- [ADR-002: Idempotency and at-least-once execution](docs/adr/ADR-002-idempotency-at-least-once.md)
- [ADR-003: Backpressure, concurrency limits, graceful shutdown](docs/adr/ADR-003-backpressure-concurrency-shutdown.md)
- [ADR-004: Failure recording and dead-letter retention](docs/adr/ADR-004-failure-recording-dead-letter-retention.md)
- [ADR-005: Cron scheduling with db-scheduler, first used to retry failed jobs](docs/adr/ADR-005-cron-scheduling-db-scheduler.md)

Plans:

- [001: Storage layer and job state machine](docs/plans/001-storage-layer-and-state-machine.md)
- [002: Worker pool, lease reaper, graceful shutdown, health endpoints, CI](docs/plans/002-worker-pool-reaper-shutdown.md)

## Build

```bash
mvn verify   # unit tests + integration tests (needs Docker for Testcontainers)
```

CI (`.github/workflows/ci.yml`) runs the same `mvn verify` on every push to a pull request and
uploads the jar.

## Run

```bash
DB_URL=jdbc:postgresql://localhost:5432/scheduler DB_USER=scheduler DB_PASSWORD=scheduler \
REDIS_HOST=localhost java -jar target/task-scheduler-0.1.0-SNAPSHOT.jar
```

- `GET /healthz`: liveness (process only).
- `GET /readyz`: readiness (database and Redis).
- SIGTERM / SIGINT: stop claiming, drain in-flight jobs (`scheduler.worker.drain-timeout`), release the rest.

Job code implements `com.example.scheduler.handler.JobHandler` as a Spring bean. Queues, concurrency and
timeouts are under `scheduler.worker` in `application.yml`.
