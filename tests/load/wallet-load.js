import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

const balanceReadDuration = new Trend('balance_read_duration', true);

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    wallet_reads: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 20),
      duration: __ENV.DURATION || '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<250'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';

function authenticate() {
  const email =
    __ENV.TEST_EMAIL || `k6-read-${Date.now()}-${Math.floor(Math.random() * 1e6)}@example.com`;
  const password = __ENV.TEST_PASSWORD || 'WalletPass123!';

  if (!__ENV.TEST_EMAIL) {
    const reg = http.post(
      `${BASE_URL}/api/auth/register`,
      JSON.stringify({ email, password }),
      { headers: { 'Content-Type': 'application/json' } },
    );
    if (reg.status !== 201 && reg.status !== 409) {
      throw new Error(`Register failed: HTTP ${reg.status} ${reg.body}`);
    }
  }

  const response = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ email, password }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  if (response.status !== 200 || !response.json('accessToken')) {
    throw new Error(`Login failed: HTTP ${response.status} ${response.body}`);
  }

  return response.json('accessToken');
}

export function setup() {
  const token = authenticate();

  const walletRes = http.post(
    `${BASE_URL}/api/wallets`,
    JSON.stringify({ currency: 'INR' }),
    {
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json',
      },
    },
  );
  if (walletRes.status !== 201) {
    throw new Error(`Wallet creation failed: HTTP ${walletRes.status}`);
  }

  const walletId = walletRes.json('wallet.id');

  http.post(
    `${BASE_URL}/api/transactions/deposit`,
    JSON.stringify({ walletId, amountPaise: '1000000' }),
    {
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `k6-read-seed-${Date.now()}`,
      },
    },
  );

  return { token, walletId };
}

export default function (data) {
  const listRes = http.get(`${BASE_URL}/api/wallets`, {
    headers: { Authorization: `Bearer ${data.token}` },
  });
  check(listRes, {
    'wallet list returns 200': (r) => r.status === 200,
  });

  const balRes = http.get(`${BASE_URL}/api/wallets/${data.walletId}/balance`, {
    headers: { Authorization: `Bearer ${data.token}` },
  });
  balanceReadDuration.add(balRes.timings.duration);
  check(balRes, {
    'wallet balance returns 200': (r) => r.status === 200,
  });

  if (__ENV.SLEEP_MS && Number(__ENV.SLEEP_MS) > 0) {
    sleep(Number(__ENV.SLEEP_MS) / 1000);
  }
}
