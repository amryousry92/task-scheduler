# task-scheduler

Fault-tolerant distributed task scheduler and worker engine in Java 25 (virtual threads),
Spring Boot 4.1 and PostgreSQL, with Redis for wake-up hints and rate limiting.
Lease-based locking, heartbeat recovery and idempotent execution. OpenTelemetry tracing
and k6 benchmarks are planned.

Status: design phase. Package skeleton only, no implementation yet.

- [Architecture, layout, data model, sequence diagram](docs/architecture.md)
- [ADR-001: Lease acquisition with `FOR UPDATE SKIP LOCKED`](docs/adr/ADR-001-lease-acquisition-postgres-skip-locked.md)
- [ADR-002: Idempotency and at-least-once execution](docs/adr/ADR-002-idempotency-at-least-once.md)
- [ADR-003: Backpressure, concurrency limits, graceful shutdown](docs/adr/ADR-003-backpressure-concurrency-shutdown.md)

## Build

```bash
mvn package
```
