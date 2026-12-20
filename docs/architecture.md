# Architecture

Distributed task scheduler and worker engine. Java 25, Spring Boot 4, Maven.
PostgreSQL is the **single source of truth** for jobs, leases and attempts.
Redis is an **accelerator only** (wake-up hints, rate-limit buckets). Losing Redis
must cost latency and throughput, never correctness.

## Guarantees

| Property | Guarantee |
|---|---|
| Execution | At-least-once. A job may run more than once; it never silently disappears. |
| Side effects | Effectively-once, through idempotency keys and fencing tokens (ADR-002). |
| Ordering | None. Priority and `run_at` are hints. SKIP LOCKED does not keep strict FIFO. |
| Submission | Idempotent per `(queue, idempotency_key)`. |
| Time | Lease expiry and `run_at` use the **database clock** (`now()`). Worker wall clocks are never compared with DB timestamps. |

## Directory layout

The code is split by bounded context, with hexagonal layers inside each context
(`domain` has no framework imports, `application` holds use cases and ports, and
`infrastructure` holds adapters).

```
task-scheduler/
├── pom.xml
├── docs/
│   ├── architecture.md            # this file
│   └── adr/                       # ADR-001..003
└── src/
    ├── main/
    │   ├── java/com/example/scheduler/
    │   │   ├── SchedulerApplication.java
    │   │   ├── job/                       # Context: submission and lifecycle
    │   │   │   ├── domain/                #   Job, JobState, IdempotencyKey, RetryPolicy
    │   │   │   ├── application/           #   SubmitJob, CancelJob, ReplayDeadLetter, JobRepository port
    │   │   │   └── infrastructure/
    │   │   │       ├── persistence/       #   JDBC adapter
    │   │   │       └── web/               #   REST API
    │   │   ├── execution/                 # Context: leasing and attempts
    │   │   │   ├── domain/                #   Lease, FencingToken, AttemptOutcome
    │   │   │   ├── application/           #   Acquire / Renew / Complete / Fail / Release
    │   │   │   └── infrastructure/
    │   │   │       ├── persistence/       #   SKIP LOCKED + fenced updates
    │   │   │       └── wakeup/            #   Redis pub/sub hints
    │   │   ├── handler/                   # SPI that user job code implements
    │   │   ├── worker/                    # Process runtime: poller, executor, heartbeat, shutdown
    │   │   │   └── ratelimit/             #   Redis token buckets
    │   │   ├── recovery/                  # Lease reaper, retry backoff, DLQ routing
    │   │   ├── schedule/                  # Context: recurring (cron) schedules
    │   │   │   ├── domain/                #   redrive policy (guardrails, limits)
    │   │   │   ├── application/           #   RedriveDeadJobs use case
    │   │   │   └── infrastructure/
    │   │   │       └── persistence/       #   db-scheduler task registration (trigger only)
    │   │   └── shared/                    # DB clock, ids, metric naming
    │   └── resources/
    │       ├── application.yml
    │       └── db/migration/              # Flyway
    └── test/java/com/example/scheduler/
        ├── <context>/domain/              # unit tests, no Spring
        ├── <context>/infrastructure/      # Testcontainers (Postgres, Redis)
        └── concurrency/                   # race / chaos tests (see "Test strategy")
```

Dependency rule: `domain` ← `application` ← `infrastructure`, `worker` and `recovery`.
`worker` and `recovery` call `execution.application` only, never SQL directly.
`schedule` creates jobs only through `job.application.SubmitJob`, the same path as clients.

## Data model (conceptual)

`jobs`, one row per logical job, holding its current state:

| Column | Notes |
|---|---|
| `id` | UUIDv7 (time-ordered, index-friendly) |
| `queue`, `priority`, `run_at` | scheduling |
| `idempotency_key`, `payload_hash` | `UNIQUE (queue, idempotency_key)` |
| `payload` | `jsonb`, immutable after insert |
| `state` | `PENDING`, `RUNNING`, `SUCCEEDED`, `DEAD`, `CANCELLED` |
| `attempts`, `max_attempts` | `attempts` is incremented **at acquisition**, not at failure |
| `lease_owner`, `lease_token`, `lease_expires_at` | `lease_token` is a monotonic fencing token |
| `cancel_requested`, `release_count` | read back by heartbeats; shutdown-release cap (ADR-003) |
| `last_outcome`, `last_error_type`, `last_error_message` | copy of the latest failed attempt, for listing without joins (ADR-004) |
| `dead_reason`, `dead_at` | set when `state = DEAD`: `MAX_ATTEMPTS`, `NON_RETRYABLE`, `RELEASE_CAP` (ADR-004) |
| `schedule_name`, `scheduled_for` | set for jobs fired by a schedule (ADR-005) |
| `created_at`, `updated_at` | |

Supporting tables:
- `job_attempts`: append-only, **one row for every attempt however it ended**, including lease
  expiry and shutdown release (ADR-004). Columns: token, worker, started_at, ended_at, outcome,
  error_type, error_message, error_detail.
- `job_effects`: `UNIQUE (job_id, effect_key)`, a ledger of side effects (ADR-002).
- `outbox`: events written in the same transaction as state changes and relayed asynchronously.
- `scheduled_tasks`: db-scheduler's own table, created by our Flyway migration (ADR-005).
- `jobs.redrive_count`, `jobs.last_redriven_at`: automatic retries of `DEAD` jobs (ADR-005).

Partial indexes:
- `(queue, priority, run_at) WHERE state = 'PENDING'` keeps acquisition cheap no matter how many
  terminal rows there are.
- `(queue, dead_at) WHERE state = 'DEAD'` serves the failed-jobs listing.

Retention: `SUCCEEDED` and `CANCELLED` jobs are archived after a retention window.
`DEAD` jobs and their attempts are **never archived automatically**. They stay until they are
replayed or explicitly purged (ADR-004).

## State machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: submit
    PENDING --> RUNNING: acquire (SKIP LOCKED, token+1, attempts+1)
    RUNNING --> SUCCEEDED: complete [token matches]
    RUNNING --> PENDING: fail retryable / lease expired / graceful release
    RUNNING --> DEAD: non-retryable, or attempts >= max_attempts
    PENDING --> CANCELLED: cancel
    RUNNING --> CANCELLED: cancel_requested seen via heartbeat
    DEAD --> PENDING: redrive job or operator replay (attempts reset, redrive_count+1)
    SUCCEEDED --> [*]
    CANCELLED --> [*]
```

## Sequence: submission → lease → heartbeat → failure recovery → DLQ

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant API as Scheduler API
    participant PG as PostgreSQL
    participant R as Redis
    participant WA as Worker A
    participant WB as Worker B
    participant RP as Reaper
    participant EXT as External system

    Note over C,PG: Submission (idempotent)
    C->>API: POST /jobs {queue, payload, Idempotency-Key}
    API->>PG: INSERT ... ON CONFLICT (queue, idempotency_key) DO NOTHING RETURNING id
    alt new row
        PG-->>API: id
        API->>PG: INSERT outbox(job.submitted)  [same tx]
        API--)R: PUBLISH wake:{queue}  (best effort, after commit)
        API-->>C: 201 {id}
    else key already exists
        API->>PG: SELECT id, payload_hash
        API-->>C: 200 {id} if hash matches, otherwise 409
    end

    Note over WA,PG: Lease acquisition (pull, bounded by free permits)
    R--)WA: wake hint (or poll timer fires)
    WA->>PG: UPDATE jobs SET state=RUNNING, lease_token=lease_token+1,<br/>attempts=attempts+1, lease_expires_at=now()+ttl<br/>WHERE id IN (SELECT ... WHERE state=PENDING AND run_at<=now()<br/>FOR UPDATE SKIP LOCKED LIMIT freePermits) RETURNING *
    PG-->>WA: job J, token=7
    Note right of WA: Short tx, row lock released.<br/>No DB lock is held during execution.

    Note over WA,PG: Heartbeat renewal (every ttl/3, batched)
    loop while running
        WA->>PG: UPDATE jobs SET lease_expires_at=now()+ttl<br/>WHERE (id, lease_token) IN ((J,7)) AND state=RUNNING<br/>RETURNING id, cancel_requested
        PG-->>WA: 1 row (lease held)
    end

    Note over WA,EXT: Failure: Worker A stalls (GC pause / partition)
    WA-xPG: heartbeats stop
    Note right of WA: Self-fence: no successful renewal within<br/>ttl - margin (local monotonic clock), so abort the handler.
    RP->>PG: UPDATE jobs SET state=PENDING, run_at=now()+backoff(attempts)<br/>WHERE state=RUNNING AND lease_expires_at<now()<br/>AND attempts<max_attempts (SKIP LOCKED, batched),<br/>INSERT job_attempts(outcome=LEASE_EXPIRED, worker=A)  [same tx]
    PG-->>RP: J requeued
    RP--)R: PUBLISH wake:{queue}

    WB->>PG: acquire (same SKIP LOCKED statement)
    PG-->>WB: job J, token=8
    WB->>EXT: call with Idempotency-Key = J:effect-name (stable across attempts)
    EXT-->>WB: 2xx
    WB->>PG: BEGIN, INSERT job_effects(J, effect-name) ON CONFLICT DO NOTHING,<br/>UPDATE jobs SET state=SUCCEEDED WHERE id=J AND lease_token=8, COMMIT
    PG-->>WB: 1 row, committed

    Note over WA,PG: Zombie wakes up
    WA->>PG: UPDATE jobs SET state=SUCCEEDED WHERE id=J AND lease_token=7
    PG-->>WA: 0 rows (fenced out)
    WA->>WA: discard result, log lease_lost, metric++

    Note over WB,PG: Dead-letter routing (another job K, attempts exhausted)
    WB->>PG: acquire K (token=3, attempts=3 of max 3)
    WB->>WB: handler throws (retryable)
    WB->>PG: UPDATE jobs SET state=DEAD, dead_reason=MAX_ATTEMPTS, last_error_*=...<br/>WHERE id=K AND lease_token=3,<br/>INSERT job_attempts(outcome=FAILED_RETRYABLE, error_*),<br/>INSERT outbox(job.dead_lettered)  [one tx]
    Note over RP,PG: Same routing if K crash-loops its worker:<br/>the reaper sees attempts>=max_attempts, sets DEAD<br/>and records a LEASE_EXPIRED attempt.
    C->>API: GET /jobs/failed?queue=... (reason, attempts, last error)
    C->>API: POST /jobs/K/replay (operator)
    API->>PG: UPDATE jobs SET state=PENDING, attempts=0 WHERE id=K AND state=DEAD
```

## Failure modes and races (summary)

| Scenario | Outcome | Mechanism |
|---|---|---|
| Worker crashes mid-job | Job re-runs after `ttl` | Reaper requeues expired lease |
| Worker stalls > ttl, then resumes | Late writes rejected | Fencing token predicate on every UPDATE |
| Zombie and new owner both call external API | One logical effect | Stable `job_id:effect` idempotency key (ADR-002) |
| Reaper and heartbeat race on the same row | Serialized by row lock; exactly one predicate wins | Both are single-row conditional UPDATEs |
| Completion arrives after reaper requeue but before re-acquire | Rejected | `state = 'RUNNING'` in predicate |
| Poison job crashes the worker each time | Goes to DEAD after `max_attempts` | `attempts` incremented at acquisition |
| Duplicate submission (client retry) | Same job id returned | `UNIQUE (queue, idempotency_key)` |
| Same key, different payload | 409 | `payload_hash` comparison |
| Redis down | Polling fallback, rate limits fail closed (no acquisition) | Redis never authoritative |
| PG failover (async replica) | Recent acquisitions/completions may be lost and replayed | At-least-once absorbs it; effects deduped |
| Clock skew between workers | No effect on correctness | Only the DB clock decides expiry |
| SIGTERM | Drain, then explicit release | ADR-003 |
| SIGKILL / OOM | Lease expiry | Reaper |
| Job fails for good | Kept as `DEAD` with reason and full attempt history | ADR-004 |
| Schedule fired twice (node died mid-fire) | One job created | Idempotency key `schedule:{name}:{scheduled_time}` (ADR-005) |
| Scheduler down across fire times | One catch-up run | db-scheduler recurring task (ADR-005) |

## Test strategy (to be built alongside the code)

- **Domain unit tests**: state transitions, backoff, retry classification.
- **Testcontainers integration**: real PostgreSQL and Redis, with the exact SQL used in production.
- **Concurrency suite**: N workers × M jobs racing; assert that every job reaches a terminal state, that
  `SUCCEEDED` count equals the job count, and that `job_effects` holds no duplicates.
- **Chaos cases**: pause heartbeats past ttl (zombie), kill the worker mid-handler, restart Redis, terminate the
  PG connection mid-transaction, send SIGTERM during execution.
