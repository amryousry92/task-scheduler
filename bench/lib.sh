#!/usr/bin/env bash
# Shared helpers for bench/run.sh and chaos/run.sh.

sql() {
  docker compose exec -T postgres psql -U scheduler -d scheduler -tA -v ON_ERROR_STOP=1 -c "$1"
}

# Waits until no job with the given key prefix is PENDING, RETRYING or RUNNING.
wait_for_drain() {
  local prefix=$1 timeout=$2 started=$SECONDS open
  while true; do
    open=$(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${prefix}-%' AND state IN ('PENDING','RETRYING','RUNNING')")
    if [[ $open -eq 0 ]]; then
      return 0
    fi
    if (( SECONDS - started > timeout )); then
      echo "Timed out after ${timeout}s with ${open} jobs still open" >&2
      return 1
    fi
    sleep 2
  done
}

print_states() {
  local prefix=$1
  echo "Job states:"
  sql "SELECT '  ' || state || ': ' || count(*) FROM jobs WHERE idempotency_key LIKE '${prefix}-%' GROUP BY state ORDER BY state"
}
