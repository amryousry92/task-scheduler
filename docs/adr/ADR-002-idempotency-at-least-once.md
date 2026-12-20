# ADR-002: Idempotency and at-least-once execution without duplicate side effects

- Status: Accepted
- Date: 2026-12-20

## Context

ADR-001 gives at-least-once execution. A job can run twice when:
- the worker dies after the side effect but before `complete` commits,
- a zombie keeps running after its lease expired,
- PG failover loses a committed completion,
- a client retries a submission.

Exactly-once *execution* is impossible across a network. The aim is exactly-once
*effects*: duplicates may run, but the outside world observes each effect once.

## Decision

Idempotency is enforced at three layers.

### 1. Submission

- `UNIQUE (queue, idempotency_key)`, with the key supplied by the client (`Idempotency-Key` header).
- `INSERT ... ON CONFLICT DO NOTHING RETURNING id`. On conflict, read the existing row:
  - payload equal under `jsonb` equality (key order and whitespace ignored) → return the existing id (200),
  - different payload → 409. The key was reused with different content.
- Keys are kept for at least the client's retry window (default 7 days), and longer than the archive
  move for terminal jobs, so that a late retry cannot create a second job.

### 2. Effects inside our own database (exactly-once)

A handler can return DB writes that the engine commits **in the same transaction** as the fenced
completion:

```
BEGIN
  <handler's local writes>
  INSERT INTO job_effects (job_id, effect_key) VALUES (...) ON CONFLICT DO NOTHING
  UPDATE jobs SET state = 'COMPLETED' WHERE id = :id AND lease_token = :token AND state = 'RUNNING'
  -- 0 rows → ROLLBACK everything (we were fenced out)
  INSERT INTO outbox (...)
COMMIT
```

Because the fencing check and the effect commit or roll back together, a zombie cannot apply local effects.

### 3. External effects (effectively-once)

External systems cannot see our fencing token, so we rely on idempotency instead:
- The engine derives the **effect idempotency key** `"{job_id}:{effect_name}"`. It is stable
  across attempts. It is **not** attempt- or token-scoped, which would defeat the purpose.
- The handler passes the key to every external call (`Idempotency-Key` header, Stripe-style).
- For targets without idempotency support, the handler first records intent in `job_effects`
  (`status = PENDING`) in its own transaction, performs the call, then marks it `DONE`. On retry, a
  `PENDING` effect means "outcome unknown": the handler must **query** the target to reconcile
  before it calls again. This is a handler obligation, documented in the SPI.
- Where the target accepts a fencing token or version (for example conditional writes), the handler passes
  `lease_token` as well.

### Events

State changes publish through the transactional **outbox**. The relay delivers at-least-once,
and consumers deduplicate on `event_id`.

## Handler contract (SPI)

1. Handlers must be idempotent with respect to `effect_key`.
2. Handlers must not keep the result of a run whose completion returned "lease lost".
3. Handlers must react to cancellation (interrupt or `HandlerContext.isCancelled()`)
   within the self-fence margin.
4. Errors are classified: `RetryableException` → backoff; `NonRetryableException` → `DEAD_LETTER` immediately.
   Unknown exceptions count as retryable.

## Failure analysis

| Failure point | Result |
|---|---|
| Crash before external call | Retry calls it once |
| Crash after external call, before completion commit | Retry calls again with the same key; target deduplicates |
| Zombie and new owner call concurrently | Same key; target returns the same result to both |
| Zombie tries to commit local effects | Token predicate fails → whole tx rolls back |
| Completion committed, then lost by failover | Job re-runs; `job_effects` (if replicated) or target dedupe absorbs it |
| Target lacks idempotency and outcome is unknown | Reconcile-before-retry, using the `PENDING` effect row |

## Consequences

- Correctness depends partly on handler authors. Mitigation: SPI helpers (`ctx.effect("name", call)`)
  and a test kit that runs each handler twice and asserts that the effects are unchanged.
- `job_effects` grows with effect count and must be archived together with terminal jobs.
- Retry backoff: exponential with full jitter, `base × 2^attempt`, capped. This avoids thundering herds
  after a downstream outage.
