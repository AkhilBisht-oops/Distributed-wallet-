import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
} from "vitest";
import { randomUUID } from "node:crypto";
import { cleanupUserData, createTestContext } from "./helpers/test-cluster.js";

const { cluster, redis, app } = createTestContext();
const createdUserIds: string[] = [];

async function registerAndLogin(emailPrefix = "wallet") {
  const email = `${emailPrefix}-${randomUUID()}@example.com`;
  const password = "WalletPass123!";
  const reg = await app.inject({
    method: "POST",
    url: "/api/auth/register",
    payload: { email, password },
  });
  expect(reg.statusCode).toBe(201);
  const userId = reg.json().user.id as string;
  createdUserIds.push(userId);

  const login = await app.inject({
    method: "POST",
    url: "/api/auth/login",
    payload: { email, password },
  });
  expect(login.statusCode).toBe(200);
  return { userId, token: login.json().accessToken as string };
}

describe("Wallet API & Ownership", () => {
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

  it("creates wallets deterministically on assigned shards and lists them", async () => {
    const { token } = await registerAndLogin();

    const createRes = await app.inject({
      method: "POST",
      url: "/api/wallets",
      headers: { authorization: `Bearer ${token}` },
      payload: { currency: "INR" },
    });

    expect(createRes.statusCode).toBe(201);
    const created = createRes.json().wallet;
    expect(created.balance).toBe("0");
    expect(created.reservedBalance).toBe("0");
    expect(created.balanceUnit).toBe("paise");
    expect(["shard-0", "shard-1"]).toContain(created.shardId);
    expect(cluster.router.getShardForWallet(created.id)).toBe(created.shardId);

    const listRes = await app.inject({
      method: "GET",
      url: "/api/wallets",
      headers: { authorization: `Bearer ${token}` },
    });
    expect(listRes.statusCode).toBe(200);
    expect(listRes.json().wallets).toHaveLength(1);
    expect(listRes.json().wallets[0].id).toBe(created.id);
  });

  it("enforces wallet ownership and rejects unauthorized access", async () => {
    const owner = await registerAndLogin("owner");
    const stranger = await registerAndLogin("stranger");

    const createRes = await app.inject({
      method: "POST",
      url: "/api/wallets",
      headers: { authorization: `Bearer ${owner.token}` },
      payload: {},
    });
    const walletId = createRes.json().wallet.id as string;

    // Unauthenticated request
    const noAuth = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletId}`,
    });
    expect(noAuth.statusCode).toBe(401);

    // Populate Redis cache as owner, then verify stranger still gets 404
    const ownerBal = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletId}/balance`,
      headers: { authorization: `Bearer ${owner.token}` },
    });
    expect(ownerBal.statusCode).toBe(200);

    const strangerGet = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletId}`,
      headers: { authorization: `Bearer ${stranger.token}` },
    });
    expect(strangerGet.statusCode).toBe(404);

    const strangerBal = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletId}/balance`,
      headers: { authorization: `Bearer ${stranger.token}` },
    });
    expect(strangerBal.statusCode).toBe(404);

    const strangerTx = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletId}/transactions`,
      headers: { authorization: `Bearer ${stranger.token}` },
    });
    expect(strangerTx.statusCode).toBe(404);
  });

  it("rejects invalid currency and invalid wallet UUID", async () => {
    const { token } = await registerAndLogin();

    const badCurrency = await app.inject({
      method: "POST",
      url: "/api/wallets",
      headers: { authorization: `Bearer ${token}` },
      payload: { currency: "USD" },
    });
    expect(badCurrency.statusCode).toBe(400);

    const badId = await app.inject({
      method: "GET",
      url: "/api/wallets/not-a-uuid/balance",
      headers: { authorization: `Bearer ${token}` },
    });
    expect(badId.statusCode).toBe(400);
  });
});
