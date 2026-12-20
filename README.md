# task-scheduler

Fault-tolerant distributed task scheduler and worker engine in Java 25 (virtual threads),
Spring Boot 4.1 and PostgreSQL, with Redis for wake-up hints and rate limiting and db-scheduler for cron triggers.
Lease-based locking, heartbeat recovery and idempotent execution. OpenTelemetry tracing
and k6 benchmarks are planned.

Status: storage layer and job state machine implemented (plan 001). Worker runtime, Redis and scheduler not yet.

- [Architecture, layout, data model, sequence diagram](docs/architecture.md)
- [ADR-001: Lease acquisition with `FOR UPDATE SKIP LOCKED`](docs/adr/ADR-001-lease-acquisition-postgres-skip-locked.md)
- [ADR-002: Idempotency and at-least-once execution](docs/adr/ADR-002-idempotency-at-least-once.md)
- [ADR-003: Backpressure, concurrency limits, graceful shutdown](docs/adr/ADR-003-backpressure-concurrency-shutdown.md)
- [ADR-004: Failure recording and dead-letter retention](docs/adr/ADR-004-failure-recording-dead-letter-retention.md)
- [ADR-005: Cron scheduling with db-scheduler, first used to retry failed jobs](docs/adr/ADR-005-cron-scheduling-db-scheduler.md)

Plans:

- [001: Storage layer and job state machine](docs/plans/001-storage-layer-and-state-machine.md)

## Build

```bash
mvn verify   # unit tests + integration tests (needs Docker for Testcontainers)
```
