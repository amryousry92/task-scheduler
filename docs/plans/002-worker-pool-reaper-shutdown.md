# Plan 002: Worker pool, lease reaper, graceful shutdown, health endpoints, CI

Branch: `feature/worker-pool-and-reaper`

## Goal

1. Bounded worker pool: pulls jobs, runs handlers with a per-job timeout, and sends periodic
   heartbeats that extend the lease while the job runs.
2. Background lease reaper: finds expired leases (crashed or stalled workers) and re-queues the
   orphaned jobs through the existing fenced state machine.
3. Graceful shutdown on SIGINT/SIGTERM: stop claiming, wait for in-flight jobs up to a configurable
   drain timeout, then release unfinished leases.
4. `/healthz` (liveness) and `/readyz` (readiness: DB + Redis).
5. CI pipeline that runs tests and builds the package on every push to a pull request.

## Decisions

| Topic | Decision |
|---|---|
| No handler for a job type | Retryable failure (`NoHandlerException`), so rolling deploys don't dead-letter jobs. Dead-letters only after `max_attempts`. (Confirmed.) |
| CI trigger | `pull_request` only (every push to a PR). No merge rule for now. (Confirmed.) |
| Health endpoints | Spring Boot Actuator health groups exposed at `server:/healthz` and `server:/readyz`. Liveness = `livenessState` only, so a DB or Redis outage never restarts pods. Readiness = `readinessState`, `db`, `redis`. Default, conventional choice. |
| Job timeout | Per queue, from config. The job's `OpContext` gets the deadline; on expiry the handler thread is interrupted and the attempt fails as retryable (`JobTimeoutException`). |
| Heartbeat | One dedicated platform thread renews all held leases in one statement every `heartbeat-interval`. A lease not renewed for `lease-ttl − self-fence-margin` is self-fenced: the handler is cancelled and its result dropped. |
| Shutdown | `SmartLifecycle` stop: stop pollers → drain up to `drain-timeout` → cancel remaining jobs → wait `cancel-grace` → release their leases (attempt refunded, `release_count + 1`; over `release-cap` → `DEAD_LETTER RELEASE_CAP`). Jobs that ignore interruption keep their lease, and the reaper recovers them after the TTL. |
| Out of scope | `cancel_requested` handling (no cancel API yet), Redis wake-up hints, rate limiting, outbox, redrive job, branch protection. |

## Phases

Docker must be running for `*IT` tests.

### Phase 1: Release in the storage layer
- `LeaseRepository.release` + `JdbcLeaseRepository`: fenced `RUNNING → PENDING`, attempt refunded,
  `release_count + 1`, `RELEASED` attempt row; over the cap → `DEAD_LETTER` (`RELEASE_CAP`).
- `AttemptService.release`.
- Tests in `JdbcLeaseRepositoryIT`: release refunds the attempt; release over the cap dead-letters; stale token → `LOST`.
- Verify: `mvn -q verify -Dtest=skip -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=JdbcLeaseRepositoryIT` → passes.

### Phase 2: Handler SPI and worker pool
- `handler`: `JobHandler`, `JobContext`, `HandlerRegistry`.
- `worker`: `WorkerProperties`, `WorkerPool` (SmartLifecycle), `QueueRunner`, `HeartbeatService`, `RunningJob`,
  `JobTimeoutException`, `NoHandlerException`.
- `WorkerPoolIT`: completes jobs with concurrency ≤ limit; failure → RETRYING; non-retryable → DEAD_LETTER;
  timeout → RETRYING with `JobTimeoutException`; heartbeat keeps a 1 s lease alive for a 2.5 s job with
  the reaper running; lost lease cancels the handler and writes nothing; unknown type → RETRYING;
  shutdown drains, releases, dead-letters at the cap, abandons jobs that ignore interruption, and stops claiming.
- Verify: `mvn -q verify -Dtest=skip -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=WorkerPoolIT` → passes.

### Phase 3: Lease reaper service
- `recovery/LeaseReaper` (SmartLifecycle, fixed-delay loop, batches until a short batch).
- `LeaseReaperIT`: a claimed job that is never renewed is re-queued with a `LEASE_EXPIRED` attempt,
  then picked up and completed by a worker pool.
- Verify: `mvn -q verify -Dtest=skip -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=LeaseReaperIT` → passes.

### Phase 4: Spring wiring, health endpoints, shutdown signal
- `SchedulerConfiguration` + `application.yml`: worker, reaper, actuator groups, Redis timeouts, startup
  check that `drain-timeout + cancel-grace` fits in `spring.lifecycle.timeout-per-shutdown-phase`.
- `HealthEndpointsIT` (Postgres + Redis containers): `/healthz` 200, `/readyz` 200 listing `db` and `redis`.
- `HealthEndpointsRedisDownIT`: Redis unreachable → `/readyz` 503, `/healthz` still 200.
- `ShutdownSignalIT`: starts the packaged jar, waits for `/readyz` 200, sends SIGTERM, expects exit code 143
  within the shutdown budget and the pool's stop log lines in order.
- Verify: `mvn -q clean verify` → all tests pass.

### Phase 5: CI and docs
- `.github/workflows/ci.yml`: on `pull_request`, JDK 25 (Temurin), `mvn -B -ntp verify`, upload the jar
  and, on failure, the test reports.
- README, ADR-003 (final defaults), this plan.
- Verify: workflow YAML parses; `mvn -q clean verify` → exit 0; `git status --porcelain` → only files from this plan.
