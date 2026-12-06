import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    hot_account_burst: {
      executor: 'constant-vus',
      vus: 24,
      duration: '15s',
    },
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://host.docker.internal:8080';
const SRC_ID = __ENV.SRC_ID;
const DST_ID = __ENV.DST_ID;
const STRATEGY = __ENV.STRATEGY || 'SHARDED_MICROBATCH';

export default function () {
  const key = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const payload = JSON.stringify({
    referenceId: `K6-${__VU}-${__ITER}`,
    postings: [
      { accountId: SRC_ID, currency: 'USD', direction: 'DEBIT', amountMinor: 10 },
      { accountId: DST_ID, currency: 'USD', direction: 'CREDIT', amountMinor: 10 },
    ],
  });

  const res = http.post(`${BASE_URL}/api/v1/entries`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': key,
      'X-Ledger-Strategy': STRATEGY,
    },
  });

  check(res, {
    'status is 201': (r) => r.status === 201,
  });
}
