import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

/**
 * Project Ariel — Grafana k6 Open-Loop Arrival-Rate, Autoscaling (HPA/KEDA) & Tail-Latency Suite
 *
 * Uses k6's OPEN-LOOP 'ramping-arrival-rate' executor (avoiding Coordinated Omission!)
 * and reports the full tail-latency spectrum up to P99.9 and MAX.
 *
 * Run with:
 *   k6 run tests/k6/ariel-scale-and-chaos.js
 */
export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
  scenarios: {
    open_loop_payment_arrivals: {
      executor: 'ramping-arrival-rate',
      startRate: 200,
      timeUnit: '1s',
      preAllocatedVUs: 250,
      maxVUs: 2000,
      stages: [
        { duration: '30s', target: 1000 },  // Stage 1: Warmup at 1,000 arrivals/sec
        { duration: '1m',  target: 10000 }, // Stage 2: 10x Open-Loop Spike (Triggers K8s HPA & KEDA)
        { duration: '2m',  target: 10000 }, // Stage 3: Sustained 10k RPS Peak (Zero Coordinated Omission)
        { duration: '30s', target: 0 },     // Stage 4: Scale-down cool-off
      ],
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<10', 'p(99)<15', 'p(99.9)<35'], // Fast-Path Tail-Latency SLOs
    http_req_failed: ['rate<0.01'],                            // Availability SLA > 99% during burst
    dropped_iterations: ['count==0'],                          // Proves generator kept true open-loop schedule
  },
};

const GATEWAY_URL = __ENV.GATEWAY_URL || 'http://localhost:8080';

export default function () {
  const tenantId = `tenant-scale-${__VU % 20}`;
  const idempotencyKey = uuidv4();

  const payload = JSON.stringify({
    accountId: `acc-${__VU}-${__ITER % 100}`,
    counterpartyId: 'merchant-flash-sale',
    amount: 99.95,
    currency: 'USD',
    region: 'US-EAST',
    deviceFingerprint: `fp-k6-${__VU}`,
    metadata: { scenario: 'k6-open-loop-arrival-rate' },
  });

  const headers = {
    'Content-Type': 'application/json',
    'X-Tenant-Id': tenantId,
    'Idempotency-Key': idempotencyKey,
  };

  // 1. Primary Fast-Path Transaction Post (no artificial sleep inside open-loop arrival iteration!)
  const res = http.post(`${GATEWAY_URL}/api/v1/transactions`, payload, { headers });
  check(res, {
    'status is 202 Accepted or 429 RateLimited': (r) => r.status === 202 || r.status === 429,
  });

  // 2. Simulate 10% network retry rate with identical Idempotency-Key
  if (__ITER % 10 === 0 && res.status === 202) {
    const retryRes = http.post(`${GATEWAY_URL}/api/v1/transactions`, payload, { headers });
    check(retryRes, {
      'idempotent replay returns 200 OK': (r) => r.status === 200,
    });
  }
}
