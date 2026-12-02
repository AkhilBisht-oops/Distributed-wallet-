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

async function registerAndLogin(prefix = "tx") {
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

describe("Transactions, Idempotency & Cross-Shard Transfers", () => {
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

  it("handles deposit, withdrawal, and same-shard transfer with balanced entries", async () => {
    const user = await registerAndLogin("same-shard");
    const walletA = await createWalletOnShard(cluster, user.userId, "shard-0");
    const walletB = await createWalletOnShard(cluster, user.userId, "shard-0");

    const dep = await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": `dep-${randomUUID()}`,
      },
      payload: { walletId: walletA, amountPaise: "50000" },
    });
    expect(dep.statusCode).toBe(201);
    expect(dep.json().executionMode).toBe("SINGLE_SHARD_ACID");
    expect(dep.json().transaction.status).toBe("COMPLETED");

    const transfer = await app.inject({
      method: "POST",
      url: "/api/transactions/transfer",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": `xfer-${randomUUID()}`,
      },
      payload: {
        sourceWalletId: walletA,
        destinationWalletId: walletB,
        amountPaise: "15000",
      },
    });
    expect(transfer.statusCode).toBe(201);
    expect(transfer.json().executionMode).toBe("SINGLE_SHARD_ACID");
    expect(transfer.json().transaction.status).toBe("COMPLETED");

    const withdraw = await app.inject({
      method: "POST",
      url: "/api/transactions/withdraw",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": `wd-${randomUUID()}`,
      },
      payload: { walletId: walletB, amountPaise: "5000" },
    });
    expect(withdraw.statusCode).toBe(201);

    const balA = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletA}/balance`,
      headers: { authorization: `Bearer ${user.token}` },
    });
    const balB = await app.inject({
      method: "GET",
      url: `/api/wallets/${walletB}/balance`,
      headers: { authorization: `Bearer ${user.token}` },
    });

    expect(balA.json().balance).toBe("35000");
    expect(balB.json().balance).toBe("10000");
  });

  it("executes cross-shard transfers asynchronously with reserved funds and status tracking", async () => {
    const sender = await registerAndLogin("sender");
    const recipient = await registerAndLogin("recipient");

    const sourceId = await createWalletOnShard(cluster, sender.userId, "shard-0");
    const destId = await createWalletOnShard(cluster, recipient.userId, "shard-1");

    await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${sender.token}`,
        "idempotency-key": `seed-${randomUUID()}`,
      },
      payload: { walletId: sourceId, amountPaise: "10000" },
    });

    const xferRes = await app.inject({
      method: "POST",
      url: "/api/transactions/transfer",
      headers: {
        authorization: `Bearer ${sender.token}`,
        "idempotency-key": `cross-${randomUUID()}`,
      },
      payload: {
        sourceWalletId: sourceId,
        destinationWalletId: destId,
        amountPaise: "4000",
      },
    });

    expect(xferRes.statusCode).toBe(202);
    const body = xferRes.json();
    expect(body.executionMode).toBe("CROSS_SHARD_ASYNC");
    expect(body.transaction.status).toBe("PENDING");
    expect(body.transaction.sagaState).toBe("DEBIT_RESERVED");
    const sagaId = body.transaction.id as string;

    // Immediately after reserve: spendable=6000, reserved=4000
    const srcBalPending = await app.inject({
      method: "GET",
      url: `/api/wallets/${sourceId}/balance`,
      headers: { authorization: `Bearer ${sender.token}` },
    });
    expect(srcBalPending.json().balance).toBe("6000");
    expect(srcBalPending.json().reservedBalance).toBe("4000");

    // Status endpoint shows PENDING before worker processes it
    const pendingStatus = await app.inject({
      method: "GET",
      url: `/api/transactions/${sagaId}/status`,
      headers: { authorization: `Bearer ${sender.token}` },
    });
    expect(pendingStatus.statusCode).toBe(200);
    expect(pendingStatus.json().transaction.status).toBe("PENDING");

    // Run coordinator to settle
    const coordinator = new SagaCoordinator(cluster, redis);
    const settled = await coordinator.driveSaga(sagaId);
    expect(settled.status).toBe("COMPLETED");

    // Status endpoint now shows COMPLETED with full step trail
    const finalStatus = await app.inject({
      method: "GET",
      url: `/api/transactions/${sagaId}/status`,
      headers: { authorization: `Bearer ${sender.token}` },
    });
    expect(finalStatus.statusCode).toBe(200);
    expect(finalStatus.json().transaction.status).toBe("COMPLETED");
    expect(finalStatus.json().transaction.sagaState).toBe("COMPLETED");
    expect(finalStatus.json().transaction.steps.length).toBeGreaterThanOrEqual(4);

    // Final balances: source=6000 (reserved=0), dest=4000
    const srcFinal = await app.inject({
      method: "GET",
      url: `/api/wallets/${sourceId}/balance`,
      headers: { authorization: `Bearer ${sender.token}` },
    });
    const dstFinal = await app.inject({
      method: "GET",
      url: `/api/wallets/${destId}/balance`,
      headers: { authorization: `Bearer ${recipient.token}` },
    });
    expect(srcFinal.json().balance).toBe("6000");
    expect(srcFinal.json().reservedBalance).toBe("0");
    expect(dstFinal.json().balance).toBe("4000");
  });

  it("enforces idempotent replay and rejects conflicting key reuse across shards", async () => {
    const user = await registerAndLogin("idem");
    const wallet0 = await createWalletOnShard(cluster, user.userId, "shard-0");
    const wallet1 = await createWalletOnShard(cluster, user.userId, "shard-1");

    const key = `idem-key-${randomUUID()}`;

    const first = await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": key,
      },
      payload: { walletId: wallet0, amountPaise: "2500" },
    });
    expect(first.statusCode).toBe(201);
    expect(first.json().replayed).toBe(false);

    // Exact replay returns cached result and does not double-credit
    const replay = await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": key,
      },
      payload: { walletId: wallet0, amountPaise: "2500" },
    });
    expect(replay.statusCode).toBe(200);
    expect(replay.json().replayed).toBe(true);
    expect(replay.json().transaction.id).toBe(first.json().transaction.id);

    // Reusing the same key for a different amount or different wallet on shard-1 fails with 409
    const conflict = await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${user.token}`,
        "idempotency-key": key,
      },
      payload: { walletId: wallet1, amountPaise: "2500" },
    });
    expect(conflict.statusCode).toBe(409);
    expect(conflict.json().error).toBe("IdempotencyConflict");

    const bal = await app.inject({
      method: "GET",
      url: `/api/wallets/${wallet0}/balance`,
      headers: { authorization: `Bearer ${user.token}` },
    });
    expect(bal.json().balance).toBe("2500");
  });

  it("rejects insufficient funds, invalid payloads, and unauthorized source wallet access", async () => {
    const owner = await registerAndLogin("owner2");
    const attacker = await registerAndLogin("attacker");
    const ownerWallet = await createWalletOnShard(cluster, owner.userId, "shard-0");
    const attackerWallet = await createWalletOnShard(
      cluster,
      attacker.userId,
      "shard-1",
    );

    // Insufficient funds
    const overdraw = await app.inject({
      method: "POST",
      url: "/api/transactions/withdraw",
      headers: {
        authorization: `Bearer ${owner.token}`,
        "idempotency-key": `wd-fail-${randomUUID()}`,
      },
      payload: { walletId: ownerWallet, amountPaise: "100" },
    });
    expect(overdraw.statusCode).toBe(409);
    expect(overdraw.json().error).toBe("InsufficientFunds");

    // Unauthorized transfer from someone else's wallet
    const steal = await app.inject({
      method: "POST",
      url: "/api/transactions/transfer",
      headers: {
        authorization: `Bearer ${attacker.token}`,
        "idempotency-key": `steal-${randomUUID()}`,
      },
      payload: {
        sourceWalletId: ownerWallet,
        destinationWalletId: attackerWallet,
        amountPaise: "50",
      },
    });
    expect(steal.statusCode).toBe(404);

    // Float or negative amount rejected
    const floatAmount = await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${owner.token}`,
        "idempotency-key": `float-${randomUUID()}`,
      },
      payload: { walletId: ownerWallet, amountPaise: "10.50" },
    });
    expect(floatAmount.statusCode).toBe(400);

    // Self-transfer rejected
    const selfXfer = await app.inject({
      method: "POST",
      url: "/api/transactions/transfer",
      headers: {
        authorization: `Bearer ${owner.token}`,
        "idempotency-key": `self-${randomUUID()}`,
      },
      payload: {
        sourceWalletId: ownerWallet,
        destinationWalletId: ownerWallet,
        amountPaise: "10",
      },
    });
    expect(selfXfer.statusCode).toBe(400);
  });
});
