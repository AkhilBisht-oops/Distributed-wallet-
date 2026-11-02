import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  scenarios: {
    wallet_reads: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 10),
      duration: __ENV.DURATION || '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const EMAIL = __ENV.TEST_EMAIL;
const PASSWORD = __ENV.TEST_PASSWORD;

export function setup() {
  if (!EMAIL || !PASSWORD) {
    throw new Error('Set TEST_EMAIL and TEST_PASSWORD environment variables.');
  }

  const response = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ email: EMAIL, password: PASSWORD }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  check(response, {
    'login succeeded': (r) => r.status === 200,
    'access token returned': (r) => Boolean(r.json('accessToken')),
  });

  if (response.status !== 200 || !response.json('accessToken')) {
    throw new Error(`Login failed: HTTP ${response.status}`);
  }

  return { token: response.json('accessToken') };
}

export default function (data) {
  const response = http.get(`${BASE_URL}/api/wallets`, {
    headers: { Authorization: `Bearer ${data.token}` },
  });

  check(response, {
    'wallet list returns 200': (r) => r.status === 200,
  });

  sleep(1);
}
