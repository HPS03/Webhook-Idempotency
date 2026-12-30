// k6 load test: 50,000 signed webhooks, 30% of them duplicates.
//
//   docker compose --profile loadtest run --rm k6          (or ./load-test/run.sh for run + verification)
//
// Every request gets a global iteration number i (shared across all virtual users). Whether
// request i is a duplicate, and of which earlier event, is a pure function of i. VUs cannot
// share memory, so this is how all of them agree on the same duplicate pattern:
//   - 70% of requests carry a NEW event (eventId derived from i)
//   - 30% re-send an event from the last ~200 requests, byte-identical, the way a gateway retry
//     would, so many duplicates race their original or each other on different VUs.
// After the run, verify.sh checks the database: every unique event applied once, none twice.

import http from 'k6/http';
import crypto from 'k6/crypto';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const TOTAL = parseInt(__ENV.TOTAL || '50000', 10);
const DUP_PERCENT = parseInt(__ENV.DUP_PERCENT || '30', 10);
const VUS = parseInt(__ENV.VUS || '50', 10);
const WINDOW = 200; // a duplicate re-sends one of the previous WINDOW events
const TARGET = __ENV.TARGET || 'http://localhost:8080/webhooks/payments';
const SECRET = __ENV.SECRET || 'dev-secret-change-me';
const RUN_ID = __ENV.RUN_ID || 'adhoc'; // same for every VU: comes from the environment
const BASE_TIME = Date.parse('2026-01-01T00:00:00Z');

const originals = new Counter('webhooks_original');
const duplicates = new Counter('webhooks_duplicate');

export const options = {
  scenarios: {
    webhooks: { executor: 'shared-iterations', vus: VUS, iterations: TOTAL, maxDuration: '20m' },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],   // < 0.1% non-2xx
    checks: ['rate>0.999'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// Small integer hash: deterministic "randomness" per iteration.
function hash(i, salt) {
  let x = (Math.imul(i, 0x9e3779b1) + salt) >>> 0;
  x ^= x >>> 16;
  x = Math.imul(x, 0x45d9f3b) >>> 0;
  x ^= x >>> 16;
  return x >>> 0;
}

function isDuplicate(i) {
  return i > 0 && hash(i, 1) % 100 < DUP_PERCENT;
}

/** The logical event that request i carries (follows the duplicate chain back to an original). */
function logicalEvent(i) {
  while (isDuplicate(i)) {
    i = i - 1 - (hash(i, 2) % Math.min(i, WINDOW));
  }
  return i;
}

function body(j) {
  // Fixed field order and values per j, so every copy of event j is byte-identical.
  return JSON.stringify({
    eventId: `evt_${RUN_ID}_${j}`,
    eventType: 'PAYMENT_SUCCESS',
    paymentId: `pay_${RUN_ID}_${j}`,
    orderId: `ord_${RUN_ID}_${j}`,
    amountMinor: 1000 + (j % 100000),
    currency: 'INR',
    occurredAt: new Date(BASE_TIME + j * 1000).toISOString(),
  });
}

export function setup() {
  let unique = 0;
  for (let i = 0; i < TOTAL; i++) {
    if (!isDuplicate(i)) unique++;
  }
  console.log(`run=${RUN_ID} total=${TOTAL} expectedUnique=${unique} expectedDuplicates=${TOTAL - unique}`);
  return { expectedUnique: unique };
}

export default function () {
  const i = exec.scenario.iterationInTest;
  const duplicate = isDuplicate(i);
  const payload = body(logicalEvent(i));

  // Signed per request with a fresh timestamp, exactly like WebhookSignature.sign().
  const t = Math.floor(Date.now() / 1000);
  const signature = crypto.hmac('sha256', SECRET, `${t}.${payload}`, 'hex');

  const res = http.post(TARGET, payload, {
    headers: { 'Content-Type': 'application/json', 'X-Webhook-Signature': `t=${t},v1=${signature}` },
    tags: { kind: duplicate ? 'duplicate' : 'original' },
  });
  check(res, { 'status is 200': (r) => r.status === 200 });
  (duplicate ? duplicates : originals).add(1);
}
