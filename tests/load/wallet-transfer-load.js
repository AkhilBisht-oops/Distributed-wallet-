import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const transferDuration = new Trend('transfer_duration');
const transferSuccess = new Rate('transfer_success_rate');
const successfulTransfers = new Counter('successful_transfers');

export const options = {
  scenarios: {
    wallet_transfers: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 10),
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
const EMAIL = __ENV.TEST_EMAIL;
const PASSWORD = __ENV.TEST_PASSWORD;

const headers = (token, key) => ({
  Authorization: `Bearer ${token}`,
  'Content-Type': 'application/json',
  'Idempotency-Key': key,
});

export function setup() {
  if (!EMAIL || !PASSWORD) {
    throw new Error('Set TEST_EMAIL and TEST_PASSWORD');
  }

  // Login
  const loginResponse = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ email: EMAIL, password: PASSWORD }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  if (loginResponse.status !== 200) {
    throw new Error(`Login failed: ${loginResponse.status}`);
  }

  const token = loginResponse.json('accessToken');

  if (!token) {
    throw new Error('Access token missing');
  }

  const vus = Number(__ENV.VUS || 10);
  const pairs = [];

  // Create one independent wallet pair per VU
  for (let i = 0; i < vus; i++) {
    const sourceResponse = http.post(
      `${BASE_URL}/api/wallets`,
      JSON.stringify({ currency: 'INR' }),
      { headers: headers(token, `setup-source-${Date.now()}-${i}`) }
    );

    const destinationResponse = http.post(
      `${BASE_URL}/api/wallets`,
      JSON.stringify({ currency: 'INR' }),
      { headers: headers(token, `setup-destination-${Date.now()}-${i}`) }
    );

    if (sourceResponse.status < 200 || sourceResponse.status >= 300 ||
        destinationResponse.status < 200 || destinationResponse.status >= 300) {
      throw new Error(`Wallet creation failed for VU ${i + 1}`);
    }

    const sourceId = sourceResponse.json('wallet.id');
    const destinationId = destinationResponse.json('wallet.id');

    if (!sourceId || !destinationId) {
      throw new Error('Wallet ID missing from API response');
    }

    // Seed source wallet with ₹10,000
    const depositResponse = http.post(
      `${BASE_URL}/api/transactions/deposit`,
      JSON.stringify({
        walletId: sourceId,
        amountPaise: '1000000',
      }),
      {
        headers: headers(
          token,
          `setup-deposit-${Date.now()}-${i}`
        ),
      }
    );

    if (depositResponse.status < 200 || depositResponse.status >= 300) {
      throw new Error(`Initial deposit failed for VU ${i + 1}`);
    }

    pairs.push({
      sourceId,
      destinationId,
    });
  }

  return { token, pairs };
}

export default function (data) {
  const pair = data.pairs[__VU - 1];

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
        `transfer-${__VU}-${__ITER}-${Date.now()}`
      ),
    }
  );

  const success = response.status >= 200 && response.status < 300;

  transferDuration.add(response.timings.duration);
  transferSuccess.add(success);

  if (success) {
    successfulTransfers.add(1);
  }

  check(response, {
    'transfer successful': () => success,
    'transaction ID returned': (r) =>
      Boolean(r.json('transaction.id')),
  });
}