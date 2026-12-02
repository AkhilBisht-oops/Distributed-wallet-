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
  TEST_ADMIN_KEY,
} from "./helpers/test-cluster.js";
import { ReconciliationService } from "../src/services/reconciliation.service.js";
import { SagaCoordinator } from "../src/services/saga-coordinator.js";
import { publishPendingOutboxEvents } from "../src/services/outbox.service.js";

const { cluster, redis, app } = createTestContext();
const createdUserIds: string[] = [];

describe("Ledger Immutability, Balance Integrity & Reconciliation", () => {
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

  it("enforces ledger immutability and commit-time balance triggers on PostgreSQL shards", async () => {
    const email = `imm-${randomUUID()}@example.com`;
    const reg = await app.inject({
      method: "POST",
      url: "/api/auth/register",
      payload: { email, password: "WalletPass123!" },
    });
    const userId = reg.json().user.id as string;
    createdUserIds.push(userId);

    const login = await app.inject({
      method: "POST",
      url: "/api/auth/login",
      payload: { email, password: "WalletPass123!" },
    });
    const token = login.json().accessToken as string;

    const walletId = await createWalletOnShard(cluster, userId, "shard-0");
    const dep = await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${token}`,
        "idempotency-key": `imm-dep-${randomUUID()}`,
      },
      payload: { walletId, amountPaise: "1000" },
    });
    const txId = dep.json().transaction.id as string;
    const shard = cluster.getShard("shard-0");

    // 1. UPDATE on LedgerEntry is rejected by LedgerEntry_immutable trigger
    await expect(
      shard.ledgerEntry.updateMany({
        where: { transactionId: txId },
        data: { amount: 9999n },
      }),
    ).rejects.toThrow(/immutable/i);

    // 2. DELETE on LedgerEntry is rejected by LedgerEntry_immutable trigger
    await expect(
      shard.ledgerEntry.deleteMany({
        where: { transactionId: txId },
      }),
    ).rejects.toThrow(/immutable/i);

    // 3. Unbalanced Transaction commit is rejected by deferrable constraint trigger
    const badTxId = randomUUID();
    await expect(
      shard.$transaction(async (tx) => {
        await tx.transaction.create({
          data: {
            id: badTxId,
            userId,
            type: "DEPOSIT",
            kind: "STANDARD",
            status: "COMPLETED",
            amount: 500n,
            destinationWalletId: walletId,
            idempotencyKey: `unbal-${randomUUID()}`,
            requestHash: "bad",
          },
        });
        await tx.ledgerEntry.create({
          data: {
            transactionId: badTxId,
            walletId,
            accountCode: `WALLET:${walletId}`,
            direction: "CREDIT",
            amount: 500n,
          },
        });
      }),
    ).rejects.toThrow(/unbalanced|invalid/i);
  });

  it("detects inconsistent balances, stuck transfers, and failed outbox events, and protects admin route", async () => {
    const email = `rec-${randomUUID()}@example.com`;
    const reg = await app.inject({
      method: "POST",
      url: "/api/auth/register",
      payload: { email, password: "WalletPass123!" },
    });
    const userId = reg.json().user.id as string;
    createdUserIds.push(userId);

    const login = await app.inject({
      method: "POST",
      url: "/api/auth/login",
      payload: { email, password: "WalletPass123!" },
    });
    const token = login.json().accessToken as string;

    const src = await createWalletOnShard(cluster, userId, "shard-0");
    const dst = await createWalletOnShard(cluster, userId, "shard-1");

    await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${token}`,
        "idempotency-key": `rec-dep-${randomUUID()}`,
      },
      payload: { walletId: src, amountPaise: "5000" },
    });

    const xfer = await app.inject({
      method: "POST",
      url: "/api/transactions/transfer",
      headers: {
        authorization: `Bearer ${token}`,
        "idempotency-key": `rec-xfer-${randomUUID()}`,
      },
      payload: {
        sourceWalletId: src,
        destinationWalletId: dst,
        amountPaise: "1000",
      },
    });
    const sagaId = xfer.json().transaction.id as string;

    // Drive saga to completion and flush outbox
    await new SagaCoordinator(cluster, redis).driveSaga(sagaId);
    if ((await redis.ping()) === "connected") {
      await publishPendingOutboxEvents(cluster.coord, "coordinator", redis, 100);
      await publishPendingOutboxEvents(cluster.getShard("shard-0"), "shard-0", redis, 100);
      await publishPendingOutboxEvents(cluster.getShard("shard-1"), "shard-1", redis, 100);
    }

    // Admin route rejects unauthorized callers
    const unauthAdmin = await app.inject({
      method: "GET",
      url: "/api/admin/reconciliation",
    });
    expect(unauthAdmin.statusCode).toBe(401);

    // Before tampering: if Redis was connected and flushed all outbox events, report is healthy
    const recon = new ReconciliationService(cluster);
    if ((await redis.ping()) === "connected") {
      const cleanReport = await recon.run(60);
      expect(cleanReport.healthy).toBe(true);
      expect(cleanReport.summary.balanceMismatchCount).toBe(0);
      expect(cleanReport.summary.incompleteTransferCount).toBe(0);
    }

    // Inject 3 distinct anomalies:
    // A. Tamper wallet balance without ledger entry
    await cluster.getShard("shard-0").wallet.update({
      where: { id: src },
      data: { balance: 999999n },
    });

    // B. Create a stuck incomplete saga
    const stuckSagaId = randomUUID();
    await cluster.coord.transferSaga.create({
      data: {
        id: stuckSagaId,
        userId,
        idempotencyKey: `stuck-${randomUUID()}`,
        requestHash: "stuck",
        sourceWalletId: src,
        destinationWalletId: dst,
        sourceShard: "shard-0",
        destinationShard: "shard-1",
        amount: 100n,
        status: "CREDIT_PENDING",
        retryCount: 5,
      },
    });

    // C. Create a failed outbox event
    await cluster.coord.outboxEvent.create({
      data: {
        id: randomUUID(),
        aggregateType: "TransferSaga",
        aggregateId: stuckSagaId,
        eventType: "TRANSFER_SAGA_COMPLETED",
        sequence: 5,
        payload: { sagaId: stuckSagaId },
        status: "FAILED",
        attempts: 10,
        lastError: "Simulated dead-letter outbox failure",
      },
    });

    const dirtyRes = await app.inject({
      method: "GET",
      url: "/api/admin/reconciliation",
      headers: { "x-admin-key": TEST_ADMIN_KEY },
    });
    expect(dirtyRes.statusCode).toBe(409);
    const dirty = dirtyRes.json();
    expect(dirty.healthy).toBe(false);
    expect(dirty.balanceMismatches.some((m: { walletId: string }) => m.walletId === src)).toBe(true);
    expect(dirty.incompleteTransfers.some((t: { sagaId: string }) => t.sagaId === stuckSagaId)).toBe(true);
    expect(dirty.stuckOutboxEvents.some((e: { aggregateId: string }) => e.aggregateId === stuckSagaId)).toBe(true);
  });
});
