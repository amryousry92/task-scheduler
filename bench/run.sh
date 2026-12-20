#!/usr/bin/env bash
# Load test: k6 submits jobs over HTTP, then waits until the workers finish them and reports
# throughput and end-to-end latency from Postgres. Fails if k6 thresholds fail or any job did not complete.
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=bench/lib.sh
source bench/lib.sh

RATE=${RATE:-200}
DURATION=${DURATION:-30s}
JOB_MS=${JOB_MS:-20}
BASE_URL=${BASE_URL:-http://localhost:8080}
API_KEY=${API_KEY:-local-dev-key}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-180}
RUN_ID="bench-$(date +%s)"

echo "== k6: ${RATE} jobs/s for ${DURATION}, handler ${JOB_MS} ms, run ${RUN_ID}"
# Sample container CPU and memory while the load runs; the peaks are reported below.
stats_file=$(mktemp)
( while true; do
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' >>"$stats_file" 2>/dev/null
    sleep 2
  done ) &
sampler_pid=$!
trap 'kill "$sampler_pid" 2>/dev/null || true; rm -f "$stats_file"' EXIT

k6_status=0
k6 run --quiet -e BASE_URL="$BASE_URL" -e API_KEY="$API_KEY" -e RATE="$RATE" -e DURATION="$DURATION" -e JOB_MS="$JOB_MS" \
  -e RUN_ID="$RUN_ID" bench/submit.js || k6_status=$?
kill "$sampler_pid" 2>/dev/null || true

submitted=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%'")
echo "== Submitted ${submitted} jobs; waiting for workers to drain (timeout ${DRAIN_TIMEOUT}s)"
drained=0
wait_for_drain "$RUN_ID" "$DRAIN_TIMEOUT" || drained=$?

print_states "$RUN_ID"
echo "Results (copy into the README benchmark table):"
# Throughput: completed jobs / (first submit -> last completion).
sql "SELECT '  throughput: ' || round(count(*) / greatest(extract(epoch FROM max(completed_at) - min(created_at)), 0.001), 1) || ' jobs/s'
       FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%' AND state = 'COMPLETED'"
# Pickup latency: submit -> first claim (first attempt's lease acquisition).
sql "WITH pickup AS (
       SELECT extract(epoch FROM min(a.started_at) - j.created_at) * 1000 AS ms
         FROM jobs j JOIN job_attempts a ON a.job_id = j.id
        WHERE j.idempotency_key LIKE '${RUN_ID}-%'
        GROUP BY j.id, j.created_at)
     SELECT '  pickup latency p50/p95/p99: '
            || round(percentile_cont(0.50) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' / '
            || round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' / '
            || round(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' ms'
       FROM pickup"
sql "SELECT '  end-to-end p50/p95/p99: '
            || round((percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)) * 1000)::numeric, 0) || ' / '
            || round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)) * 1000)::numeric, 0) || ' / '
            || round((percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)) * 1000)::numeric, 0) || ' ms'
       FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%' AND state = 'COMPLETED'"
echo "  peak resources during load (CPU % of one core, memory):"
LC_ALL=C awk '
  function mib(v,  n) { n = v + 0; if (v ~ /GiB/) return n * 1024; if (v ~ /KiB/) return n / 1024; if (v ~ /B$/ && v !~ /iB/) return n / 1048576; return n }
  { name = $1; sub(/^task-scheduler-/, "", name); cpu = $2; sub(/%/, "", cpu)
    if (cpu + 0 > max_cpu[name]) max_cpu[name] = cpu + 0
    if (mib($3) > max_mem[name]) max_mem[name] = mib($3) }
  END { for (n in max_cpu) printf "    %-14s cpu %6.1f%%   mem %7.1f MiB\n", n, max_cpu[n], max_mem[n] }' "$stats_file" | sort

completed=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN_ID}-%' AND state = 'COMPLETED'")
if [[ $k6_status -ne 0 ]]; then
  echo "FAIL: k6 thresholds failed (exit ${k6_status})"; exit 1
fi
if [[ $drained -ne 0 || $completed -ne $submitted ]]; then
  echo "FAIL: ${completed}/${submitted} jobs completed"; exit 1
fi
echo "PASS: ${completed}/${submitted} jobs completed"
