# ADR-004: Failure recording and dead-letter retention

- Status: Accepted, amended 2026-12-20 (state names, `dead_letter_entries`)
- Date: 2026-12-20

## Context

Failed jobs must be stored together with the reason they failed, so they can be listed, understood
and retried (ADR-005). The earlier design had a single `last_error` field, and two failure paths
left no record at all: lease expiry (worker crash, OOM, stall) and shutdown release. Those are
the hardest failures to debug, so they need a record too.

## Decision

### 1. Every attempt leaves exactly one `job_attempts` row

The row is written in the **same transaction** as the state change that ends the attempt, whoever
makes that change:

| `outcome` | Written by | Error columns |
|---|---|---|
| `COMPLETED` | worker, fenced complete | empty |
| `FAILED_RETRYABLE` | worker, fenced fail | from the handler exception |
| `FAILED_PERMANENT` | worker, fenced fail (`NonRetryableException`) | from the handler exception |
| `LEASE_EXPIRED` | reaper | `error_type = LeaseExpired`, last heartbeat time in the message |
| `RELEASED` | worker during shutdown (ADR-003) | empty |
| `CANCELLED` | worker after seeing `cancel_requested` | empty |

A stalled worker's result rejected by the fencing check is **not** stored as an attempt. The
attempt was already closed by the reaper as `LEASE_EXPIRED`, and the late result is not trusted.
It is recorded as a log line and a `lease_lost` metric.

### 2. Structured error, capped and sanitised

| Column | Content | Cap |
|---|---|---|
| `error_type` | exception class name (root cause) | 256 chars |
| `error_message` | root-cause message | 2 KB |
| `error_detail` | stack trace of the root cause, then the outermost exception type | 16 KB |

- Values are truncated, never rejected. Writing a failure must never block the state change.
- Handlers can implement `SafeMessage` to provide a message without payload data. Otherwise the
  engine stores the exception message as-is, and handler authors must not put secrets or personal data
  in exception messages. This is a documented SPI rule.

### 3. Failed jobs stay on the `jobs` table as `DEAD_LETTER`, with an entry log

- On the move to `DEAD_LETTER`, the engine sets `dead_reason`, `dead_at` and the `last_*` copies of the final attempt.
- `dead_reason` is one of:
  - `MAX_ATTEMPTS`: retryable failures used up `max_attempts`
  - `NON_RETRYABLE`: handler threw `NonRetryableException`
  - `RELEASE_CAP`: released at shutdown too many times (ADR-003)
- The job row is **not moved** to another table. Replay and redrive stay a single fenced `UPDATE`.
- **Amendment:** each dead-lettering also inserts an immutable `dead_letter_entries` row (reason,
  attempts, lease token, final error, `redriven_at`). It is written in the same statement as the
  state change, so the two cannot disagree. A job that is redriven and fails again gets a second
  entry, so the full dead-letter history survives redrives. `UNIQUE (job_id, lease_token)` allows
  one entry per attempt.

### 4. Retention

- `DEAD_LETTER` jobs, their attempts and their effects are **never archived automatically**. They leave only
  through redrive (ADR-005), manual replay, or an explicit purge.
- `COMPLETED` / `CANCELLED` jobs are deleted after a retention window (default 14 days) by
  `RetentionService`, in batches using `SKIP LOCKED`; their attempts are deleted with them (FK cascade).
  The idempotency key is released at the same time. (Implemented in plan 004; deleted, not archived.)
- Manual replay: `POST /jobs/{id}/replay` (`DEAD_LETTER → PENDING`, attempts reset, latest entry marked `redriven_at`).

### 5. Read API

- `GET /jobs/failed?queue=&reason=&since=&limit=&cursor=` lists jobs with reason, attempts,
  redrive count and last error. It is served by the partial index `(queue, dead_at) WHERE state = 'DEAD_LETTER'`.
- `GET /jobs/{id}/attempts` returns the full attempt history.

## Consequences

- One query answers "why did this job fail?", including crashes the handler never saw.
- The `DEAD_LETTER` backlog grows until redriven or purged. A metric and alert on `DEAD_LETTER` count per queue are part of the observability phase.
- Storage per attempt is bounded (about 18 KB at worst).
