# Plan 004: Review follow-ups

Branch: `fix/review-followups`. Implements the recommendations made after plan 003.

| # | Item | Change |
|---|---|---|
| 1 | CI failed on PR #4. **Cause (from the log, read once `gh` was signed in): Maven Central answered HTTP 429 Too Many Requests on the first download (Spring Boot parent POM). Not a code problem** | Retried dependency-download step with backoff before `verify`; resolver retry settings in `.mvn/maven.config`; Maven `[ERROR]` lines become annotations so future failures are readable without logs |
| 2 | No merge rule on `main` | Needs repo admin: documented steps in README (ruleset requiring the `test and package` and `docker image` checks) |
| 3 | Redis outage makes every pod unready though nothing uses Redis | Readiness = `readinessState, db` by default; `READINESS_CHECKS` re-adds `redis` when it is used. **Reverses the plan 002 requirement on purpose** |
| 4 | `upload-artifact@v4` targets Node 20 | Bump to v5 |
| 5 | Tables grow forever | `RetentionService`: deletes `COMPLETED`/`CANCELLED` jobs older than `scheduler.retention.finished-after` (14 d) in batches; attempts cascade; `DEAD_LETTER` kept. V3 partial index for the scan |
| 6 | `cancel_requested` unused | `POST /jobs/{id}/cancel`: queued → `CANCELLED` now; running → flag, heartbeat cancels the handler, worker records `CANCELLED` |
| 7 | No replay | `POST /jobs/{id}/replay`: `DEAD_LETTER → PENDING`, attempts reset, `redrive_count + 1`, entry marked `redriven_at` |
| 8 | No payload size limit | `scheduler.api.max-payload-bytes` (64 KiB) → 413 |
| 9 | Every instance runs the queue-depth query | `scheduler.metrics.queue-depth.enabled`; compose enables it on `app` only |
| 10 | No API auth; actuator on the public port | API key (`X-API-Key`, constant-time compare). Startup fails without a key unless `scheduler.api.auth-enabled=false`. Actuator on management port 8081; `/healthz` and `/readyz` stay on 8080 |
| 11 | Default DB credentials in `application.yml`; Grafana anonymous admin | No credential defaults (startup fails without them); Grafana anonymous viewer, admin password from env |
| 12 | No Maven wrapper | `mvnw` (Maven 3.9.9); CI uses it |
| 13 | No dependency updates | Dependabot for Maven, GitHub Actions, Docker (weekly) |
| 14 | `docker compose up` needs a host-built jar | Multi-stage Dockerfile (`runtime` builds in Docker); `prebuilt` target for `make up`; CI job builds the image |
| 15 | Timing assertions may flake on slow runners | Widen bounds on shutdown and crash-recovery assertions |
| 16 | Personal repo resolves through a work Maven mirror locally | README note: the wrapper and CI use Maven Central |

## Verification

- `mvn -q clean verify` → all tests pass, including new tests for cancel, replay, auth, payload limit,
  retention and readiness with and without Redis.
- `make lint` → ok. `make bench` → passes with the API key and the management port.
- Multi-stage image build, the Maven wrapper's download from Central and the CI changes **can't be verified
  on this machine** (Maven Central is blocked by the VPN). The PR's CI run verifies them.
- `git status --porcelain` → only files from this plan.
