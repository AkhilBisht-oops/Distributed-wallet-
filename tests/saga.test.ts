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
import { ReconciliationService } from "../src/services/reconciliation.service.js";

const { cluster, redis, app } = createTestContext();
const createdUserIds: string[] = [];

async function setupCrossShardPair(initialPaise = "10000") {
  const email = `saga-${randomUUID()}@example.com`;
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
  const token = login.json().accessToken as string;

  const src = await createWalletOnShard(cluster, userId, "shard-0");
  const dst = await createWalletOnShard(cluster, userId, "shard-1");

  await app.inject({
    method: "POST",
    url: "/api/transactions/deposit",
    headers: {
      authorization: `Bearer ${token}`,
      "idempotency-key": `seed-${randomUUID()}`,
    },
    payload: { walletId: src, amountPaise: initialPaise },
  });

  return { userId, token, src, dst };
}

async function initiateTransfer(
  token: string,
  src: string,
  dst: string,
  amountPaise: string,
) {
  const res = await app.inject({
    method: "POST",
    url: "/api/transactions/transfer",
    headers: {
      authorization: `Bearer ${token}`,
      "idempotency-key": `saga-xfer-${randomUUID()}`,
    },
    payload: {
      sourceWalletId: src,
      destinationWalletId: dst,
      amountPaise,
    },
  });
  expect(res.statusCode).toBe(202);
  return res.json().transaction.id as string;
}

describe("Cross-Shard Saga Recovery & Compensation", () => {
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

  it("compensates cleanly when destination wallet does not exist", async () => {
    const { token, src } = await setupCrossShardPair("5000");

    // Pick a UUID that routes to shard-1 but does not exist in shard-1
    let missingDst = randomUUID();
    while (cluster.router.getShardForWallet(missingDst) !== "shard-1") {
      missingDst = randomUUID();
    }

    const sagaId = await initiateTransfer(token, src, missingDst, "2000");
    const coordinator = new SagaCoordinator(cluster, redis, 5000, 10);

    const finalSaga = await coordinator.driveSaga(sagaId);
    expect(finalSaga.status).toBe("COMPENSATED");
    expect(finalSaga.compensationTxId).toBeTruthy();

    const srcWallet = await cluster
      .getShard("shard-0")
      .wallet.findUniqueOrThrow({ where: { id: src } });
    expect(srcWallet.balance).toBe(5000n);
    expect(srcWallet.reservedBalance).toBe(0n);

    // Verify fence prevents any late credit for this aborted saga
    const fence = await cluster
      .getShard("shard-1")
      .sagaFence.findUnique({ where: { sagaId } });
    expect(fence?.status).toBe("ABORTED");
  });

  it("recovers from crash after destination credit before coordinator confirm without double-crediting", async () => {
    const { token, src, dst } = await setupCrossShardPair("5000");
    const sagaId = await initiateTransfer(token, src, dst, "1200");
    const coordinator = new SagaCoordinator(cluster, redis, 5000, 5);

    // Step 1: destination credit succeeds on shard-1, then worker crashes BEFORE coordDb confirms
    await expect(
      coordinator.advanceOneStep(sagaId, {
        afterCreditBeforeConfirm: () => {
          throw new Error("Simulated worker crash after credit");
        },
      }),
    ).resolves.toMatchObject({ status: "CREDIT_PENDING" });

    // Destination was already credited once on shard-1
    const dstMid = await cluster
      .getShard("shard-1")
      .wallet.findUniqueOrThrow({ where: { id: dst } });
    expect(dstMid.balance).toBe(1200n);

    // Step 2: recovered worker retries (reset nextRetryAt to now) and completes without double-crediting!
    await cluster.coord.transferSaga.update({
      where: { id: sagaId },
      data: { nextRetryAt: new Date() },
    });

    const completed = await coordinator.driveSaga(sagaId);
    expect(completed.status).toBe("COMPLETED");

    const dstFinal = await cluster
      .getShard("shard-1")
      .wallet.findUniqueOrThrow({ where: { id: dst } });
    const srcFinal = await cluster
      .getShard("shard-0")
      .wallet.findUniqueOrThrow({ where: { id: src } });
    expect(dstFinal.balance).toBe(1200n);
    expect(srcFinal.balance).toBe(3800n);
    expect(srcFinal.reservedBalance).toBe(0n);
  });

  it("recovers from crash during settle and during compensation without duplicating ledger effects", async () => {
    // 1. Crash after settle on source shard before coordinator marks COMPLETED
    const pair1 = await setupCrossShardPair("4000");
    const saga1 = await initiateTransfer(pair1.token, pair1.src, pair1.dst, "1000");
    const coordinator = new SagaCoordinator(cluster, redis, 5000, 5);

    const confirmed1 = await coordinator.advanceOneStep(saga1);
    expect(confirmed1.status).toBe("CREDIT_CONFIRMED");

    await coordinator.advanceOneStep(saga1, {
      afterSettleBeforeComplete: () => {
        throw new Error("Crash after source settle");
      },
    });

    await cluster.coord.transferSaga.update({
      where: { id: saga1 },
      data: { nextRetryAt: new Date() },
    });
    const done1 = await coordinator.driveSaga(saga1);
    expect(done1.status).toBe("COMPLETED");

    const src1 = await cluster
      .getShard("shard-0")
      .wallet.findUniqueOrThrow({ where: { id: pair1.src } });
    expect(src1.balance).toBe(3000n);
    expect(src1.reservedBalance).toBe(0n);

    // 2. Crash after compensation on source shard before coordinator marks COMPENSATED
    const pair2 = await setupCrossShardPair("4000");
    let missingDst = randomUUID();
    while (cluster.router.getShardForWallet(missingDst) !== "shard-1") {
      missingDst = randomUUID();
    }
    const saga2 = await initiateTransfer(pair2.token, pair2.src, missingDst, "1000");

    const compensating = await coordinator.advanceOneStep(saga2);
    expect(compensating.status).toBe("COMPENSATING");

    await coordinator.advanceOneStep(saga2, {
      afterCompensateBeforeMark: () => {
        throw new Error("Crash after source compensation");
      },
    });

    await cluster.coord.transferSaga.update({
      where: { id: saga2 },
      data: { nextRetryAt: new Date() },
    });
    const done2 = await coordinator.driveSaga(saga2);
    expect(done2.status).toBe("COMPENSATED");

    const src2 = await cluster
      .getShard("shard-0")
      .wallet.findUniqueOrThrow({ where: { id: pair2.src } });
    expect(src2.balance).toBe(4000n);
    expect(src2.reservedBalance).toBe(0n);
  });

  it("fences and compensates after max transient credit retries, or rolls forward if destination had actually credited", async () => {
    // Case A: transient failures before credit -> hits maxRetries -> fences ABORTED -> compensates
    const pairA = await setupCrossShardPair("3000");
    const sagaA = await initiateTransfer(pairA.token, pairA.src, pairA.dst, "700");
    await cluster.coord.transferSaga.update({
      where: { id: sagaA },
      data: { maxRetries: 2 },
    });

    const coordinator = new SagaCoordinator(cluster, redis, 5000, 1);
    const failBeforeCredit = {
      beforeCredit: () => {
        throw new Error("Destination shard timeout");
      },
    };

    const step1 = await coordinator.advanceOneStep(sagaA, failBeforeCredit);
    expect(step1.status).toBe("CREDIT_PENDING");
    await cluster.coord.transferSaga.update({
      where: { id: sagaA },
      data: { nextRetryAt: new Date() },
    });

    const step2 = await coordinator.advanceOneStep(sagaA, failBeforeCredit);
    expect(step2.status).toBe("COMPENSATING");

    const finalA = await coordinator.driveSaga(sagaA);
    expect(finalA.status).toBe("COMPENSATED");

    const srcA = await cluster
      .getShard("shard-0")
      .wallet.findUniqueOrThrow({ where: { id: pairA.src } });
    const dstA = await cluster
      .getShard("shard-1")
      .wallet.findUniqueOrThrow({ where: { id: pairA.dst } });
    expect(srcA.balance).toBe(3000n);
    expect(dstA.balance).toBe(0n);

    // Case B: credit actually succeeded before crash, then hit maxRetries on next check ->
    // fence discovers existing credit and rolls FORWARD to COMPLETED!
    const pairB = await setupCrossShardPair("3000");
    const sagaB = await initiateTransfer(pairB.token, pairB.src, pairB.dst, "700");
    await cluster.coord.transferSaga.update({
      where: { id: sagaB },
      data: { maxRetries: 1 },
    });

    const discovered = await coordinator.advanceOneStep(sagaB, {
      afterCreditBeforeConfirm: () => {
        throw new Error("Simulated timeout after commit");
      },
    });
    expect(discovered.status).toBe("CREDIT_CONFIRMED");

    const finalB = await coordinator.driveSaga(sagaB);
    expect(finalB.status).toBe("COMPLETED");

    const report = await new ReconciliationService(cluster).run(60);
    expect(report.healthy).toBe(true);
  });

  it("recovers a stale INITIATED saga when API crashed after source reserve", async () => {
    const { userId, src, dst } = await setupCrossShardPair("2500");
    const sagaId = randomUUID();
    const coordinator = new SagaCoordinator(cluster, redis, 100, 10);

    // Simulate API creating INITIATED saga + reserving on source shard, then crashing
    // before updating TransferSaga to DEBIT_RESERVED.
    await cluster.coord.transferSaga.create({
      data: {
        id: sagaId,
        userId,
        idempotencyKey: `crash-init-${randomUUID()}`,
        requestHash: "abc",
        sourceWalletId: src,
        destinationWalletId: dst,
        sourceShard: "shard-0",
        destinationShard: "shard-1",
        amount: 500n,
        status: "INITIATED",
      },
    });

    const sourceShard = cluster.getShard("shard-0");
    await sourceShard.$transaction(async (tx) => {
      await tx.wallet.update({
        where: { id: src },
        data: { balance: { decrement: 500n }, reservedBalance: { increment: 500n } },
      });
      const txId = randomUUID();
      await tx.transaction.create({
        data: {
          id: txId,
          userId,
          type: "TRANSFER",
          kind: "CROSS_SHARD_RESERVE",
          status: "COMPLETED",
          amount: 500n,
          sourceWalletId: src,
          destinationWalletId: dst,
          sagaId,
          idempotencyKey: `saga:${sagaId}:reserve`,
          requestHash: "abc",
        },
      });
      await tx.ledgerEntry.createMany({
        data: [
          {
            transactionId: txId,
            walletId: src,
            accountCode: `WALLET:${src}`,
            direction: "DEBIT",
            amount: 500n,
          },
          {
            transactionId: txId,
            walletId: src,
            accountCode: `RESERVE:${src}`,
            direction: "CREDIT",
            amount: 500n,
          },
        ],
      });
    });

    const recovered = await coordinator.driveSaga(sagaId);
    expect(recovered.status).toBe("COMPLETED");

    const dstRow = await cluster
      .getShard("shard-1")
      .wallet.findUniqueOrThrow({ where: { id: dst } });
    expect(dstRow.balance).toBe(500n);
  });
});
