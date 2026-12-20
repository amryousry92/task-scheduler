// k6 load: submits demo.sleep jobs at a constant arrival rate through POST /jobs.
// Env: BASE_URL, API_KEY, RATE (jobs/s), DURATION, JOB_MS (handler sleep), FAIL_RATE, RUN_ID (key prefix).
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const API_KEY = __ENV.API_KEY || 'local-dev-key';
const RUN_ID = __ENV.RUN_ID || `k6-${Date.now()}`;
const JOB_MS = Number(__ENV.JOB_MS || 20);
const FAIL_RATE = Number(__ENV.FAIL_RATE || 0);

export const options = {
  scenarios: {
    submit: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 200),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: 50,
      maxVUs: 300,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:POST /jobs}': ['p(95)<250'],
    checks: ['rate>0.99'],
  },
};

export default function () {
  const key = `${RUN_ID}-${exec.scenario.iterationInTest}`;
  const body = JSON.stringify({
    queue: 'default',
    type: 'demo.sleep',
    payload: { ms: JOB_MS, failRate: FAIL_RATE },
  });
  const res = http.post(`${BASE_URL}/jobs`, body, {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key, 'X-API-Key': API_KEY },
    tags: { name: 'POST /jobs' },
  });
  check(res, { 'job created (201)': (r) => r.status === 201 });
}
