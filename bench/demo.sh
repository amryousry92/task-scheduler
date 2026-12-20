#!/usr/bin/env bash
# Submits a handful of demo jobs to the running stack and shows where to look.
set -euo pipefail
BASE_URL=${BASE_URL:-http://localhost:8080}
API_KEY=${API_KEY:-local-dev-key}
run="demo-$(date +%s)"

submit() {
  curl -fsS -X POST "${BASE_URL}/jobs" -H 'Content-Type: application/json' -H "X-API-Key: ${API_KEY}" \
    -H "Idempotency-Key: $1" -d "$2"
  echo
}

for i in 1 2 3 4 5; do
  submit "${run}-ok-${i}" '{"queue":"default","type":"demo.sleep","payload":{"ms":500}}'
done
submit "${run}-flaky" '{"queue":"default","type":"demo.sleep","maxAttempts":3,"payload":{"ms":100,"failRate":1.0}}'

cat <<MSG

Submitted 5 jobs that succeed and 1 that always fails (retries with backoff, then dead letter).
  Job status:  curl -H 'X-API-Key: ${API_KEY}' ${BASE_URL}/jobs/<id>
  Grafana:     http://localhost:3000  (dashboard "Task scheduler")
  Jaeger:      http://localhost:16686 (service task-scheduler: POST /jobs -> job.submit -> job.execute)
  Prometheus:  http://localhost:9090
  Stop:        make down
MSG
