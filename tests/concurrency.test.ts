import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
} from "vitest";
import { randomUUID } from "node:crypto";
import {
  cleanupUserData,
  createTestContext,
  createWalletOnShard,
} from "./helpers/test-cluster.js";
import { SagaCoordinator } from "../src/services/saga-coordinator.js";

const { cluster, redis, app } = createTestContext();
const createdUserIds: string[] = [];

async function registerAndLogin(prefix = "conc") {
  const email = `${prefix}-${randomUUID()}@example.com`;
  const password = "WalletPass123!";
  const reg = await app.inject({
    method: "POST",
    url: "/api/auth/register",
    payload: { email, password },
  });
  const userId = reg.json().user.id as string;
  createdUserIds.push(userId);

  const login = await app.inject({
    method: "POST",
    url: "/api/auth/login",
    payload: { email, password },
  });
  return { userId, token: login.json().accessToken as string };
}

describe("Concurrency Safety (Non-Negative Balances)", () => {
  beforeAll(async () => {
    await cluster.connectAll();
    await redis.connect().catch(() => {});
    await app.ready();
  });

  afterEach(async () => {
    await cleanupUserData(cluster, createdUserIds.splice(0));
  });

  afterAll(async () => {
    await app.close();
    await redis.disconnect();
    await cluster.disconnectAll();
  });

  it("prevents negative balance under 20 concurrent withdrawals racing for 500 paise", async () => {
    const user = await registerAndLogin("race-wd");
    const walletId = await createWalletOnShard(cluster, user.userId, "shard-0");

    await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": `seed-${randomUUID()}`,
      },
      payload: { walletId, amountPaise: "500" },
    });

    const attempts = Array.from({ length: 20 }, (_, i) =>
      app.inject({
        method: "POST",
        url: "/api/transactions/withdraw",
        headers: {
          authorization: `Bearer ${user.token}`,
          "idempotency-key": `conc-wd-${i}-${randomUUID()}`,
        },
        payload: { walletId, amountPaise: "100" },
      }),
    );

    const responses = await Promise.all(attempts);
    const successes = responses.filter((r) => r.statusCode === 201);
    const rejected = responses.filter((r) => r.statusCode === 409);

    expect(successes).toHaveLength(5);
    expect(rejected).toHaveLength(15);

    const finalBal = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletId}/balance`,
      headers: { authorization: `Bearer ${user.token}` },
    });
    expect(BigInt(finalBal.json().balance)).toBe(0n);
  });

  it("conserves total funds and prevents negative balances across concurrent same-shard and cross-shard transfers", async () => {
    const user = await registerAndLogin("race-xfer");
    const src = await createWalletOnShard(cluster, user.userId, "shard-0");
    const sameDst = await createWalletOnShard(cluster, user.userId, "shard-0");
    const crossDst = await createWalletOnShard(cluster, user.userId, "shard-1");

    // Seed with 1000 paise
    await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": `seed-${randomUUID()}`,
      },
      payload: { walletId: src, amountPaise: "1000" },
    });

    // Fire 15 concurrent 150-paise transfers (max 6 can succeed: 6 * 150 = 900, leaving 100)
    const requests = Array.from({ length: 15 }, (_, i) =>
      app.inject({
        method: "POST",
        url: "/api/transactions/transfer",
        headers: {
          authorization: `Bearer ${user.token}`,
          "idempotency-key": `race-xfer-${i}-${randomUUID()}`,
        },
        payload: {
          sourceWalletId: src,
          destinationWalletId: i % 2 === 0 ? crossDst : sameDst,
          amountPaise: "150",
        },
      }),
    );

    const responses = await Promise.all(requests);
    const accepted = responses.filter(
      (r) => r.statusCode === 201 || r.statusCode === 202,
    );
    const insufficient = responses.filter((r) => r.statusCode === 409);

    expect(accepted).toHaveLength(6);
    expect(insufficient).toHaveLength(9);

    // Drain all cross-shard sagas
    const coordinator = new SagaCoordinator(cluster, redis);
    for (let round = 0; round < 5; round++) {
      const processed = await coordinator.processPendingBatch(50);
      if (processed === 0) break;
    }

    const [srcRow, sameRow, crossRow] = await Promise.all([
      cluster.getShard("shard-0").wallet.findUniqueOrThrow({ where: { id: src } }),
      cluster.getShard("shard-0").wallet.findUniqueOrThrow({ where: { id: sameDst } }),
      cluster.getShard("shard-1").wallet.findUniqueOrThrow({ where: { id: crossDst } }),
    ]);

    expect(srcRow.balance).toBe(100n);
    expect(srcRow.reservedBalance).toBe(0n);
    expect(srcRow.balance + sameRow.balance + crossRow.balance).toBe(1000n);
  });
});
