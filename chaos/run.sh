#!/usr/bin/env bash
# Chaos test: steady load while worker containers are SIGKILLed (no graceful shutdown) and replaced.
# Passes only if every job completes exactly once, nothing is dead-lettered, and at least one lease
# actually expired (proof that the kills hit running jobs and the reaper recovered them).
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=bench/lib.sh
source bench/lib.sh

WORKERS=${WORKERS:-3}
DURATION=${DURATION:-60}
KILL_EVERY=${KILL_EVERY:-8}
RATE=${RATE:-40}
JOB_MS=${JOB_MS:-1500}
BASE_URL=${BASE_URL:-http://localhost:8080}
API_KEY=${API_KEY:-local-dev-key}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-240}
RUN_ID="chaos-$(date +%s)"

docker compose up -d --wait --scale worker="$WORKERS" >/dev/null
echo "== Chaos run ${RUN_ID}: ${RATE} jobs/s of ${JOB_MS} ms for ${DURATION}s, SIGKILL a worker every ${KILL_EVERY}s"

k6 run --quiet -e BASE_URL="$BASE_URL" -e API_KEY="$API_KEY" -e RATE="$RATE" -e DURATION="${DURATION}s" -e JOB_MS="$JOB_MS" \
  -e RUN_ID="$RUN_ID" bench/submit.js &
k6_pid=$!

kills=0
end=$((SECONDS + DURATION))
while (( SECONDS < end )); do
  sleep "$KILL_EVERY"
  victim=$(docker compose ps -q worker | awk 'BEGIN { srand() } { c[NR] = $0 } END { if (NR) print c[int(rand() * NR) + 1] }')
  if [[ -n $victim ]]; then
    docker kill --signal KILL "$victim" >/dev/null
    kills=$((kills + 1))
    echo "  killed worker ${victim:0:12} (kill #${kills})"
  fi
  docker compose up -d --no-recreate --scale worker="$WORKERS" worker >/dev/null 2>&1
done

k6_status=0
wait "$k6_pid" || k6_status=$?

submitted=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%'")
echo "== Submitted ${submitted} jobs, ${kills} workers killed; waiting for recovery (timeout ${DRAIN_TIMEOUT}s)"
drained=0
wait_for_drain "$RUN_ID" "$DRAIN_TIMEOUT" || drained=$?
print_states "$RUN_ID"

completed=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%' AND state = 'COMPLETED'")
dead=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%' AND state = 'DEAD_LETTER'")
duplicate_completions=$(sql "SELECT count(*) FROM (SELECT a.job_id FROM job_attempts a JOIN jobs j ON j.id = a.job_id
                              WHERE j.idempotency_key LIKE '${RUN_ID}-%' AND a.outcome = 'COMPLETED'
                              GROUP BY a.job_id HAVING count(*) > 1) d")
expired=$(sql "SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id
                WHERE j.idempotency_key LIKE '${RUN_ID}-%' AND a.outcome = 'LEASE_EXPIRED'")
rerun=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%' AND attempts > 1")
echo "Leases expired after kills: ${expired}; jobs re-run after a crash: ${rerun}; duplicate completions: ${duplicate_completions}"

status=0
[[ $k6_status -eq 0 ]] || { echo "FAIL: k6 thresholds failed (exit ${k6_status})"; status=1; }
[[ $drained -eq 0 && $completed -eq $submitted ]] || { echo "FAIL: ${completed}/${submitted} completed"; status=1; }
[[ $dead -eq 0 ]] || { echo "FAIL: ${dead} jobs dead-lettered"; status=1; }
[[ $duplicate_completions -eq 0 ]] || { echo "FAIL: ${duplicate_completions} jobs completed more than once"; status=1; }
[[ $expired -gt 0 ]] || { echo "FAIL: no lease expired, so the kills never hit a running job"; status=1; }
[[ $status -eq 0 ]] && echo "PASS: ${completed}/${submitted} completed exactly once despite ${kills} SIGKILLs"
exit $status
