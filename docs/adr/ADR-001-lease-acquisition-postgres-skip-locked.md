# ADR-001: Lease acquisition with PostgreSQL `FOR UPDATE SKIP LOCKED`

- Status: Accepted
- Date: 2026-12-20

## Context

Workers have to claim jobs so that, under normal operation, only one worker runs a
job at a time, and so that a crashed or stalled worker's job is recovered. The
candidates were PostgreSQL row locking with `SKIP LOCKED` and Redis Streams consumer
groups (`XREADGROUP`, PEL, `XAUTOCLAIM`).

## Decision

PostgreSQL owns leases. Redis Streams is not used for leasing.

1. **Acquire** in one short transaction:
   ```sql
   UPDATE jobs
      SET state = 'RUNNING', lease_owner = :worker, lease_token = lease_token + 1,
          attempts = attempts + 1, lease_expires_at = now() + :ttl
    WHERE id IN (SELECT id FROM jobs
                  WHERE queue = :q AND state IN ('PENDING', 'RETRYING') AND run_at <= now()
                  ORDER BY priority DESC, run_at
                  FOR UPDATE SKIP LOCKED
                  LIMIT :freePermits)
   RETURNING *;
   ```
   The row lock lives only for the duration of this statement. **No lock or
   transaction is held while the job executes.** The lease is a column value, not a lock.
2. **Fencing token**: `lease_token` grows on every acquisition. Every later write
   (heartbeat, complete, fail, release) includes `AND lease_token = :token AND state = 'RUNNING'`.
   If 0 rows are updated, the lease was lost, and the caller must stop and discard its result.
3. **Expiry** uses the DB clock only (`now()`). A worker also **self-fences**: if no
   renewal has succeeded within `ttl − margin`, measured with its local monotonic clock,
   it cancels the handler before the DB considers the lease expired.
4. **Recovery**: a reaper (any instance, made safe for concurrency with `SKIP LOCKED`) moves expired
   `RUNNING` rows to `RETRYING` with backoff, or to `DEAD_LETTER` when `attempts >= max_attempts`.
5. **Redis role**: after commit, `PUBLISH wake:{queue}` cuts polling latency. Hints may be
   lost or duplicated, so workers always fall back to adaptive polling.

Defaults (as implemented, `scheduler.worker.*`): `lease-ttl = 30s`, `heartbeat-interval = 5s`,
`self-fence-margin = 5s` (a job is cancelled after 25 s without a successful renewal). They are
worker-wide settings; `job-timeout` and `concurrency` are per queue.

## Race conditions addressed

| Race | Resolution |
|---|---|
| Two workers select the same row | `SKIP LOCKED`: the second skips it, so neither blocks |
| Zombie (GC pause > ttl) writes after re-acquisition | Token mismatch → 0 rows |
| Zombie writes after requeue, before re-acquisition | `state = 'RUNNING'` predicate fails |
| Heartbeat vs reaper on the same row | Row lock serializes them; the loser's predicate no longer matches |
| Poison job kills the worker before it can record failure | `attempts` was already incremented at acquire, so the reaper sends it to `DEAD_LETTER` |
| Worker clock skew | Irrelevant; expiry compares DB time with DB time |

## Consequences

Positive
- Job state, effect ledger and outbox commit **in one ACID transaction** (ADR-002). No dual write.
- Delayed jobs, priorities, cancellation, replay and ad-hoc queries are plain SQL.
- One durable system to operate, back up and reason about.

Negative / trade-offs
- **Throughput ceiling**: every state change is a row UPDATE on the primary. Rough budget:
  low thousands of transitions/sec per primary. Beyond that, partition queues across databases.
- **MVCC bloat**: frequent UPDATEs create dead tuples. Mitigations: `fillfactor` below 100 for HOT
  updates, aggressive per-table autovacuum, the partial index on claimable rows, and moving terminal rows
  to time-partitioned archive tables.
- **Polling load**: idle workers still query. Mitigated by Redis wake hints and exponential idle backoff.
- **No strict ordering**: skipped rows let later jobs overtake earlier ones. FIFO-per-key would need an
  explicit key-level lock and is out of scope.
- **Failover**: with asynchronous replication, acknowledged acquisitions or completions can be lost
  and replayed. Accepted under at-least-once; effects are deduplicated (ADR-002).
- **Connection pressure**: each poll and heartbeat uses a connection briefly. Heartbeats are batched
  per worker (`WHERE (id, lease_token) IN (...)`).

## Alternatives rejected

**Redis Streams consumer groups.** Fast, with push-style delivery. Rejected as the lease authority because:
- Durability depends on AOF `fsync` policy and failover; acknowledged messages and PEL state can be
  lost on replica promotion.
- Job state would sit in Postgres while delivery state sits in Redis. That is a dual write with no
  atomic commit between them, which brings back the duplicates and losses this design avoids.
- `XAUTOCLAIM` reclaims by idle time but provides no fencing token for downstream writes.
- Delayed jobs need a separate sorted set plus a mover process, adding another moving part.

Revisit if sustained throughput passes what a partitioned Postgres setup can handle.

**`pg_advisory_lock` held during execution.** Ties the lease to a session or connection. Pool
exhaustion, and lock loss on connection reset, is silent. Rejected.
