# ADR-005: Cron scheduling with db-scheduler, first used to retry failed jobs

- Status: Accepted
- Date: 2026-12-20

## Context

We want recurring jobs on a cron schedule, run by our own system rather than an external scheduler.
**For now there is one: retrying failed (`DEAD_LETTER`) jobs** (ADR-004). User-defined schedules may come
later.

Requirements:
- Each fire time creates at most one job, even with several app instances, a node crash mid-fire
  or a database failover.
- No leader election to build or run.
- It can also be started from a Kubernetes `CronJob` when needed.

## Decision

### 1. Library: db-scheduler, used as a trigger only

[db-scheduler](https://github.com/kagkarlsson/db-scheduler) with its Spring Boot starter.

Why db-scheduler:
- It uses one table (`scheduled_tasks`) in our existing PostgreSQL. No extra infrastructure.
- Cluster-safe: a recurring task is one row, picked by one node at a time. The
  `lock-and-fetch` polling strategy uses `SKIP LOCKED`, the same model as ADR-001.
- Built-in heartbeats and dead-execution detection, so a node that dies mid-fire is recovered.
- It has cron schedules with time zones, and a Spring Boot starter that registers task beans.

Alternatives considered:
- **Quartz** (fallback): mature, and its Spring Boot 4 starter is confirmed. Rejected as the first
  choice because it brings 11 `QRTZ_*` tables and coordinates the cluster through one lock row that
  serializes all triggers.
- **ShedLock + `@Scheduled`**: simplest, but it doesn't catch up missed fire times, and it isn't
  enough for user-defined schedules later.
- **Our own tick**: full control, but no library to learn from; this was the previous version of this ADR.

**db-scheduler only triggers.** The recurring task body does one thing: it calls
`job.application.SubmitJob` for the real work. Our engine then runs that job with leasing,
heartbeats, retries and failure recording (ADR-001 to ADR-004). We don't use db-scheduler to run
business work, so the system keeps a single execution engine.

### 2. Firing semantics

Recurring task `redrive-dead-jobs`, cron every 15 min, zone `UTC`:

```
on execution(scheduledTime):
    if a job of type system.redrive-dead-jobs is PENDING, RETRYING or RUNNING: return   // no overlap
    SubmitJob(queue = system, type = system.redrive-dead-jobs,
              idempotency_key = "schedule:redrive-dead-jobs:" + scheduledTime)
```

- **Double firing**: if a node submits the job and dies before db-scheduler records success,
  db-scheduler runs the task again. The idempotency key, built from the *scheduled* time
  (not `now()`), makes the second submit return the existing job.
- **Misfires**: if every node was down across fire times, db-scheduler runs the recurring task once
  when it comes back, then continues from the next cron time. That gives one catch-up run, never
  one per missed time.
- **Overlap**: the check above skips firing while an earlier redrive job is still queued or running.
- **Zone**: `UTC` only, to avoid DST gaps and overlaps.
- **Schema**: the `scheduled_tasks` table is created by our own Flyway migration (from the
  db-scheduler Postgres script), not by the library at startup.

### 3. Run modes

| Mode | How | When |
|---|---|---|
| Embedded (default) | db-scheduler starts with the app and is stopped first on shutdown (ADR-003 ordering) | normal deployments |
| One-shot | `--scheduler.mode=once`: submit one redrive job with key `schedule:redrive-dead-jobs:once:<minute>`, then exit 0, or non-zero on error. db-scheduler, HTTP server and workers do not start | Kubernetes `CronJob`, manual runs |

Running both at once is safe: the redrive job itself is idempotent (section 4), and the job keys
deduplicate repeated submissions within the same minute.

### 4. The redrive job (`system.redrive-dead-jobs`)

Runs on queue `system` as a normal job. It selects jobs in batches (default 500, each batch its
own transaction):

```sql
UPDATE jobs
   SET state = 'PENDING', attempts = 0, run_at = now(),
       redrive_count = redrive_count + 1, last_redriven_at = now(),
       dead_reason = NULL, dead_at = NULL
 WHERE id IN (SELECT id FROM jobs
               WHERE state = 'DEAD_LETTER'
                 AND dead_reason IN ('MAX_ATTEMPTS', 'RELEASE_CAP')
                 AND redrive_count < :maxRedrives
                 AND queue <> 'system'
                 AND dead_at <= now() - (:minDeadAge * power(2, redrive_count))
               ORDER BY dead_at
               FOR UPDATE SKIP LOCKED
               LIMIT :batch)
RETURNING id;
-- plus, in the same transaction: set redriven_at on each job's latest dead_letter_entries row,
-- and INSERT outbox(job.redriven) per id
```

Guardrails:
- **Never redrives `NON_RETRYABLE`.** The handler declared those failures permanent.
- **`max_redrives`** (default 3, per queue) stops a poison job from cycling forever. When the cap is
  reached, the job stays `DEAD_LETTER` with its reason, and the listing shows "redrives exhausted".
- **Growing delay** (`min_dead_age` default 1 h, doubled per redrive) gives a downstream outage
  time to recover.
- **Batch limit per run** keeps one run from flooding the queues. Redriven jobs then go through
  normal backpressure (ADR-003).
- **Per-queue opt-out** (`auto_redrive = false`).
- Jobs on the `system` queue are excluded, so the redrive job never redrives itself.
- Attempt history is kept. Only the `attempts` counter is reset, and earlier attempts stay in `job_attempts`.
- Running it twice is safe: the `state = 'DEAD_LETTER'` predicate and `SKIP LOCKED` mean each job is
  redriven at most once per run.

## Sequence

```mermaid
sequenceDiagram
    autonumber
    participant N1 as Node 1 (db-scheduler)
    participant N2 as Node 2 (db-scheduler)
    participant PG as PostgreSQL
    participant W as Worker (system queue)

    N1->>PG: poll scheduled_tasks (lock-and-fetch, SKIP LOCKED)
    N2->>PG: poll scheduled_tasks
    PG-->>N1: redrive-dead-jobs @ 12:15:00 (picked)
    PG-->>N2: nothing (row skipped)
    N1->>PG: SubmitJob key=schedule:redrive-dead-jobs:12:15:00 (ON CONFLICT DO NOTHING)
    N1->>PG: mark execution done, next execution 12:30:00
    W->>PG: acquire redrive job (ADR-001)
    loop batches of 500
        W->>PG: UPDATE DEAD_LETTER → PENDING (guardrails), INSERT outbox  [one tx]
    end
    W->>PG: complete [token matches]
    Note over N1,PG: If N1 dies after the submit but before marking done, db-scheduler's<br/>dead-execution detection re-runs the task on another node. The same<br/>idempotency key means no second job is created.
```

## Verification required before implementation

- db-scheduler has a release that supports Spring Boot 4 / Spring Framework 7 and Java 25.
  This could not be confirmed while writing this ADR. **If it doesn't, use Quartz with the same
  trigger-only design** (`MISFIRE_INSTRUCTION_FIRE_ONCE_NOW`, `@DisallowConcurrentExecution`).
- Confirm the cron syntax that db-scheduler's `Schedules.cron` accepts, and whether it re-runs a
  missed recurring execution once, as assumed in section 2. Integration tests must cover both.

## Consequences

- Temporary failures recover without an operator, and permanent failures stay visible.
- A broken handler cycles at most `max_redrives × max_attempts` times before it stops.
- One extra table (`scheduled_tasks`) and one library dependency.
- Adding user-defined schedules later means registering more db-scheduler tasks (or dynamic
  one-time/recurring tasks) that call `SubmitJob` in the same way.
