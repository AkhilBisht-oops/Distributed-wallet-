import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const transferDuration = new Trend('transfer_duration', true);
const transferSuccess = new Rate('transfer_success_rate');
const successfulTransfers = new Counter('successful_transfers');
const sameShardTransfers = new Counter('same_shard_transfers');
const crossShardTransfers = new Counter('cross_shard_transfers');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    wallet_transfers: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 16),
      duration: __ENV.DURATION || '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
    transfer_duration: ['p(95)<500'],
    transfer_success_rate: ['rate>0.99'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';

const headers = (token, key) => ({
  Authorization: `Bearer ${token}`,
  'Content-Type': 'application/json',
  ...(key ? { 'Idempotency-Key': key } : {}),
});

function authenticate() {
  const email =
    __ENV.TEST_EMAIL || `k6-xfer-${Date.now()}-${Math.floor(Math.random() * 1e6)}@example.com`;
  const password = __ENV.TEST_PASSWORD || 'WalletPass123!';

  if (!__ENV.TEST_EMAIL) {
    const reg = http.post(
      `${BASE_URL}/api/auth/register`,
      JSON.stringify({ email, password }),
      { headers: { 'Content-Type': 'application/json' } },
    );
    if (reg.status !== 201 && reg.status !== 409) {
      throw new Error(`Register failed: ${reg.status} ${reg.body}`);
    }
  }

  const loginResponse = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ email, password }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  if (loginResponse.status !== 200 || !loginResponse.json('accessToken')) {
    throw new Error(`Login failed: ${loginResponse.status}`);
  }

  return loginResponse.json('accessToken');
}

export function setup() {
  const token = authenticate();
  const vus = Number(__ENV.VUS || 16);
  const pairs = [];

  for (let i = 0; i < vus; i++) {
    const sourceResponse = http.post(
      `${BASE_URL}/api/wallets`,
      JSON.stringify({ currency: 'INR' }),
      { headers: headers(token) },
    );

    const destinationResponse = http.post(
      `${BASE_URL}/api/wallets`,
      JSON.stringify({ currency: 'INR' }),
      { headers: headers(token) },
    );

    if (
      sourceResponse.status < 200 ||
      sourceResponse.status >= 300 ||
      destinationResponse.status < 200 ||
      destinationResponse.status >= 300
    ) {
      throw new Error(`Wallet creation failed for VU ${i + 1}`);
    }

    const sourceId = sourceResponse.json('wallet.id');
    const destinationId = destinationResponse.json('wallet.id');

    const depositResponse = http.post(
      `${BASE_URL}/api/transactions/deposit`,
      JSON.stringify({
        walletId: sourceId,
        amountPaise: '10000000',
      }),
      {
        headers: headers(token, `setup-deposit-${Date.now()}-${i}`),
      },
    );

    if (depositResponse.status < 200 || depositResponse.status >= 300) {
      throw new Error(`Initial deposit failed for VU ${i + 1}`);
    }

    pairs.push({ sourceId, destinationId });
  }

  return { token, pairs };
}

export default function (data) {
  const pair = data.pairs[(__VU - 1) % data.pairs.length];

  const response = http.post(
    `${BASE_URL}/api/transactions/transfer`,
    JSON.stringify({
      sourceWalletId: pair.sourceId,
      destinationWalletId: pair.destinationId,
      amountPaise: '1',
    }),
    {
      headers: headers(
        data.token,
        `transfer-${__VU}-${__ITER}-${Date.now()}`,
      ),
    },
  );

  const success = response.status === 201 || response.status === 202;

  transferDuration.add(response.timings.duration);
  transferSuccess.add(success);

  if (success) {
    successfulTransfers.add(1);
    const mode = response.json('executionMode');
    if (mode === 'CROSS_SHARD_ASYNC') {
      crossShardTransfers.add(1);
    } else {
      sameShardTransfers.add(1);
    }
  }

  check(response, {
    'transfer accepted or completed': () => success,
    'transaction ID returned': (r) => Boolean(r.json('transaction.id')),
  });
}
