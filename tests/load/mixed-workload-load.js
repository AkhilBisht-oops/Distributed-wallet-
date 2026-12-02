import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const readDuration = new Trend('read_duration', true);
const writeDuration = new Trend('write_duration', true);
const opSuccessRate = new Rate('operation_success_rate');
const sameShardTransfers = new Counter('mixed_same_shard_transfers');
const crossShardTransfers = new Counter('mixed_cross_shard_transfers');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    mixed_workload: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 20),
      duration: __ENV.DURATION || '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
    operation_success_rate: ['rate>0.99'],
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
    __ENV.TEST_EMAIL || `k6-mixed-${Date.now()}-${Math.floor(Math.random() * 1e6)}@example.com`;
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
  const vus = Number(__ENV.VUS || 20);
  const pools = [];

  // Create 3 wallets per VU so both same-shard and cross-shard pairs exist
  for (let i = 0; i < vus; i++) {
    const wallets = [];
    for (let w = 0; w < 3; w++) {
      const res = http.post(
        `${BASE_URL}/api/wallets`,
        JSON.stringify({ currency: 'INR' }),
        { headers: headers(token) },
      );
      if (res.status !== 201) {
        throw new Error(`Wallet creation failed: ${res.status}`);
      }
      const wallet = res.json('wallet');
      wallets.push({ id: wallet.id, shardId: wallet.shardId });

      const dep = http.post(
        `${BASE_URL}/api/transactions/deposit`,
        JSON.stringify({ walletId: wallet.id, amountPaise: '10000000' }),
        { headers: headers(token, `mixed-seed-${Date.now()}-${i}-${w}`) },
      );
      if (dep.status !== 201) {
        throw new Error(`Seed deposit failed: ${dep.status}`);
      }
    }
    pools.push(wallets);
  }

  return { token, pools };
}

export default function (data) {
  const pool = data.pools[(__VU - 1) % data.pools.length];
  const src = pool[__ITER % pool.length];
  const dst = pool[(__ITER + 1) % pool.length];
  const roll = (__ITER + __VU) % 20;

  // 60% reads (12/20)
  if (roll < 10) {
    const res = http.get(`${BASE_URL}/api/wallets/${src.id}/balance`, {
      headers: { Authorization: `Bearer ${data.token}` },
    });
    const ok = res.status === 200;
    readDuration.add(res.timings.duration);
    opSuccessRate.add(ok);
    check(res, { 'balance read 200': () => ok });
    return;
  }

  if (roll < 12) {
    const res = http.get(
      `${BASE_URL}/api/wallets/${src.id}/transactions?limit=10`,
      { headers: { Authorization: `Bearer ${data.token}` } },
    );
    const ok = res.status === 200;
    readDuration.add(res.timings.duration);
    opSuccessRate.add(ok);
    check(res, { 'history read 200': () => ok });
    return;
  }

  // 15% deposits (3/20)
  if (roll < 15) {
    const res = http.post(
      `${BASE_URL}/api/transactions/deposit`,
      JSON.stringify({ walletId: src.id, amountPaise: '100' }),
      {
        headers: headers(
          data.token,
          `mix-dep-${__VU}-${__ITER}-${Date.now()}`,
        ),
      },
    );
    const ok = res.status === 201;
    writeDuration.add(res.timings.duration);
    opSuccessRate.add(ok);
    check(res, { 'deposit 201': () => ok });
    return;
  }

  // 5% withdrawals (1/20)
  if (roll === 15) {
    const res = http.post(
      `${BASE_URL}/api/transactions/withdraw`,
      JSON.stringify({ walletId: src.id, amountPaise: '10' }),
      {
        headers: headers(
          data.token,
          `mix-wd-${__VU}-${__ITER}-${Date.now()}`,
        ),
      },
    );
    const ok = res.status === 201;
    writeDuration.add(res.timings.duration);
    opSuccessRate.add(ok);
    check(res, { 'withdrawal 201': () => ok });
    return;
  }

  // 20% transfers (4/20) + status check for cross-shard
  const res = http.post(
    `${BASE_URL}/api/transactions/transfer`,
    JSON.stringify({
      sourceWalletId: src.id,
      destinationWalletId: dst.id,
      amountPaise: '5',
    }),
    {
      headers: headers(
        data.token,
        `mix-xfer-${__VU}-${__ITER}-${Date.now()}`,
      ),
    },
  );
  const ok = res.status === 201 || res.status === 202;
  writeDuration.add(res.timings.duration);
  opSuccessRate.add(ok);
  check(res, { 'transfer 201/202': () => ok });

  if (ok) {
    if (res.json('executionMode') === 'CROSS_SHARD_ASYNC') {
      crossShardTransfers.add(1);
      const txId = res.json('transaction.id');
      const statusRes = http.get(
        `${BASE_URL}/api/transactions/${txId}/status`,
        { headers: { Authorization: `Bearer ${data.token}` } },
      );
      readDuration.add(statusRes.timings.duration);
      check(statusRes, { 'status check 200': (r) => r.status === 200 });
    } else {
      sameShardTransfers.add(1);
    }
  }
}
