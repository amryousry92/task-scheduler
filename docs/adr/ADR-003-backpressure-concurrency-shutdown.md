# ADR-003: Backpressure, worker concurrency limits and graceful shutdown

- Status: Accepted
- Date: 2026-12-20

## Context

Workers run on Kubernetes using Java 25 virtual threads. Virtual threads cost almost nothing,
so **nothing limits concurrency implicitly**. Without explicit limits, a worker would
lease more than it can run, leases would expire under load, and jobs would run twice.
Downstream systems, the DB pool and pod memory are the real limits.

## Decision

### Concurrency limits

- Each queue a worker serves has a fixed **`Semaphore(maxConcurrency)`**. Jobs run on virtual
  threads, and the semaphore is the limit. (On Java 24+, `synchronized` no longer pins carrier
  threads, see JEP 491, so blocking JDBC and HTTP calls are fine.)
- **Pull, not push**: a poll asks for `LIMIT = availablePermits()`, and permits are taken *before*
  the acquire query. A worker never holds a lease it has no capacity to run. This is the main
  backpressure mechanism.
- Execution holds **no DB connection**. Connections are used only for acquire, heartbeat and
  complete. Pool size ≈ queues + heartbeat + reaper + headroom, independent of concurrency.

### Backpressure

| Layer | Mechanism |
|---|---|
| Submission | Per-queue/tenant backlog limit, checked against an approximate count cached for a few seconds → `429` + `Retry-After`. Protects PG from unbounded growth. |
| Acquisition | Free permits only; adaptive idle polling (100 ms → 5 s exponential, reset on a wake hint or a non-empty poll). |
| Downstream | Redis token bucket per downstream key, checked **before** acquiring. If Redis is unavailable, **fail closed**: acquire nothing and fall back to the local static limit. |
| Downstream overload signal | Handler throws `RetryableException` (429/503) → backoff with jitter. Repeated signals trip a per-queue circuit breaker that pauses acquisition. |
| Lease extension under load | Heartbeats are batched (one statement for all held leases) and run on a dedicated platform thread, so a saturated executor cannot starve them. They share the Hikari pool, which is sized so pollers, heartbeat and reaper always find a connection (job execution never holds one). |

Pause and resume per queue (an operator flag in PG) stops acquisition across the fleet without a redeploy.

### Graceful shutdown (`SIGTERM`)

Shutdown order is enforced with Spring `SmartLifecycle` phases (highest phase stops first):

1. **Readiness → OUT_OF_SERVICE** (Spring Boot availability state). The pod leaves Service endpoints, and `server.shutdown=graceful` drains in-flight HTTP.
2. **Stop acquisition**: pollers exit, the reaper on this instance stops, and no new permits are handed out.
3. **Drain**: in-flight jobs keep running and **heartbeats keep running**, until all permits return or the
   drain deadline passes.
4. **At the deadline**: interrupt the handlers that are still running, then **explicitly release** their leases:
   `UPDATE jobs SET state='PENDING', run_at=now(), attempts=attempts-1, lease_owner=NULL WHERE id=:id AND lease_token=:token AND state='RUNNING'`.
   A shutdown is not a job failure, so the attempt is refunded. A separate `release_count` is capped,
   and goes to `DEAD_LETTER` when exceeded, so that a job too long to ever finish within a deploy window
   cannot loop forever.
5. **Stop heartbeats**, then close the Redis and DB pools.

Timing budget (must hold): `drain deadline + release + pool close < spring.lifecycle.timeout-per-shutdown-phase < terminationGracePeriodSeconds − preStop sleep`.
Defaults: drain 30 s, cancel grace 5 s, call timeout 5 s, phase timeout 45 s, grace period 60 s, preStop 5 s.
The worker pool refuses to start when `drain-timeout + cancel-grace + call-timeout` is not shorter than
`spring.lifecycle.timeout-per-shutdown-phase`.

### As implemented (plan 002)

- `LeaseReaper` (phase `MAX − 500`) stops first, then `WorkerPool` (phase `MAX − 1000`), then the web
  server and the pools. Spring Boot's shutdown hook turns SIGTERM and SIGINT into this sequence;
  `ShutdownSignalIT` sends both signals to the packaged jar.
- A job claimed just before shutdown may not be registered yet when the drain ends; it checks a
  cancel-all flag right after registering and stops itself.
- Readiness (`/readyz`) = `readinessState`, `db`; liveness (`/healthz`) = `livenessState` only.
  Redis was in readiness until plan 004 removed it: nothing uses Redis yet, so an outage would have taken
  every instance out of service for nothing. `READINESS_CHECKS` adds it back once wake-up hints exist.

If the process is SIGKILLed or OOM-killed, nothing is released, and the job is recovered
through lease expiry (ADR-001) after at most `ttl`, with its attempt counted.

## Failure modes

| Scenario | Handling |
|---|---|
| Leased more than can run | Impossible by construction: permits are taken before acquire |
| Executor saturated, heartbeats delayed, leases expire | Dedicated heartbeat thread; self-fence after `lease-ttl − self-fence-margin` without a successful renewal |
| Redis outage | Polling fallback; rate limiter fails closed to local static limit |
| DB pool exhausted | Acquire fails fast (pool timeout < poll interval); in-flight jobs unaffected except completion retries |
| Handler ignores interruption at shutdown deadline | Release is skipped for it (token still valid). The JVM exits and the lease expires; ADR-002 idempotency covers the overlap |
| Rolling deploy releases many jobs at once | `run_at=now()` plus jittered polling on the remaining pods spreads the load |
| Long-running jobs (> drain window) | Should checkpoint and finish early on cancel; otherwise capped by `release_count` |

## Consequences

- Throughput per pod is explicit and tunable (`maxConcurrency` per queue) instead of emergent.
- Some capacity is idle by design (permit headroom, idle polling backoff).
- Correct shutdown depends on handlers honouring interruption; the test kit asserts this.
