# Plan 001: Storage layer and job state machine

Branch: `feature/storage-and-state-machine`

## Goal

1. Raw SQL migrations (up and down) for `jobs`, `job_attempts` and `dead_letter_entries`, with
   indexes for polling pending jobs and expired leases. Each index is explained.
2. Plain-JDBC repositories over a strict HikariCP pool, with query timeouts. Two workers can never
   hold the same lease: `FOR UPDATE SKIP LOCKED` on claim and a fencing token on every later write.
3. State machine `PENDING → RUNNING → COMPLETED / RETRYING / DEAD_LETTER` with exponential backoff and full jitter.

No ORM. Every repository method takes an `OpContext` (deadline + cancellation) as its first argument.

## Decisions (confirmed)

| Topic | Decision |
|---|---|
| States | `PENDING, RUNNING, RETRYING, COMPLETED, DEAD_LETTER, CANCELLED`. Claim picks `PENDING` and `RETRYING`. ADRs updated. |
| Dead letter | `jobs.state = DEAD_LETTER` plus an immutable `dead_letter_entries` row per dead-lettering, in the same transaction. ADR-004 amended. |
| Migrations | Flyway runs `V*.sql`. Matching down scripts live in `db/rollback/U*.sql` and are applied by an integration test (up → down → up). |
| Cancellation | Own `OpContext`: the remaining deadline becomes the JDBC query timeout, and cancelling calls `Statement.cancel()`. |

## Out of scope (later plans)

Outbox, `job_effects`, Redis, worker runtime, heartbeat scheduling, shutdown release flow,
db-scheduler and the redrive job, REST API.

## Phases

Each phase ends with the listed command passing. Docker must be running for the `*IT` tests.

### Phase 1: Dependencies and pool configuration
- `pom.xml`: add `spring-boot-testcontainers`, `testcontainers-postgresql`, `testcontainers-junit-jupiter` (test scope), and the Failsafe plugin for `*IT`.
- `application.yml`: fixed-size Hikari pool, short connection timeout, leak detection, and server-side `statement_timeout`, `lock_timeout` and `idle_in_transaction_session_timeout`.
- Verify: `mvn -q -DskipTests package` → exit 0.

### Phase 2: Domain (pure Java, tests first)
- `job/domain`: `JobState` (allowed transitions), `DeadReason`, `RetryPolicy` (backoff + full jitter).
- `execution/domain`: `AttemptOutcome`, `ErrorInfo` (truncation caps from ADR-004), `FailureDecision`, `Lease`.
- `shared`: `OpContext`, `OperationCancelledException`, `DeadlineExceededException`.
- Verify: `mvn -q test` → all unit tests pass, 0 failures.

### Phase 3: Migrations
- `db/migration/V1__core_schema.sql`, `db/rollback/U1__core_schema.sql`.
- `MigrationRollbackIT`: up → down (no tables left) → up again.
- Verify: `mvn -q verify -Dit.test=MigrationRollbackIT` → passes.

### Phase 4: JDBC helper and repositories
- `shared/jdbc/Jdbc`: connection + transaction handling, timeout from `OpContext`, cancel hook, error mapping.
- `job/application/JobRepository` + `job/infrastructure/persistence/JdbcJobRepository`: idempotent submit, find.
- `execution/application/LeaseRepository` + `execution/infrastructure/persistence/JdbcLeaseRepository`:
  claim, renew, complete, retry, dead-letter, reap expired.
- `execution/application/AttemptService`: applies `FailureDecision` (the only place transitions are decided).
- Verify: `mvn -q verify` → all unit and integration tests pass. Required IT cases:
  - 8 threads racing to claim 400 jobs: every job claimed exactly once, `attempts = 1`.
  - stale token on complete/renew/fail → rejected, row unchanged.
  - retryable failure → `RETRYING`, `run_at` in the future, one `FAILED_RETRYABLE` attempt row.
  - last attempt fails → `DEAD_LETTER`, one `dead_letter_entries` row, one attempt row.
  - non-retryable failure → `DEAD_LETTER` with `NON_RETRYABLE` on the first attempt.
  - expired lease → reaper sets `RETRYING` or `DEAD_LETTER` and writes a `LEASE_EXPIRED` attempt.
  - same idempotency key: same id; different payload → conflict; 20 concurrent submits → 1 row.
  - `OpContext` cancel and deadline both stop a running query (`pg_sleep`).

### Phase 5: Docs
- Update ADR-001..005 and `architecture.md` to the new state names, and amend ADR-004 for `dead_letter_entries`.
- Verify: `grep -rnE "SUCCEEDED|'DEAD'|state = DEAD\b|→ \`?DEAD\b" docs` → no matches outside this plan.

### Final check
- `mvn -q clean verify` → exit 0.
- `git status --porcelain` → only the files listed in this plan.
