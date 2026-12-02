import "dotenv/config";
import { randomUUID } from "node:crypto";
import { loadConfig } from "../../src/config/env.js";
import { DatabaseCluster } from "../../src/db/clients.js";
import { RedisCoordination } from "../../src/cache/redis.js";
import { buildApp } from "../../src/app.js";

export const TEST_JWT_SECRET = "test-only-secret-with-at-least-32-bytes";
export const TEST_ADMIN_KEY = "test-admin-api-key-32-bytes-long";

export function createTestContext() {
  const config = loadConfig({
    ...process.env,
    JWT_SECRET: TEST_JWT_SECRET,
    ADMIN_API_KEY: TEST_ADMIN_KEY,
  });

  const cluster = DatabaseCluster.fromConfig(
    config.coordDatabaseUrl,
    config.shards,
  );
  const redis = RedisCoordination.create(config.redisUrl, 15);

  const app = buildApp(cluster, {
    jwtSecret: TEST_JWT_SECRET,
    adminApiKey: TEST_ADMIN_KEY,
    redis,
    instanceId: "test-api-1",
    logger: false,
  });

  return { config, cluster, redis, app };
}

/**
 * Generates a wallet ID that deterministically routes to `targetShardId`
 * and creates the Wallet row on that shard.
 */
export async function createWalletOnShard(
  cluster: DatabaseCluster,
  userId: string,
  targetShardId: string,
  currency = "INR",
): Promise<string> {
  for (let i = 0; i < 1000; i++) {
    const candidate = randomUUID();
    if (cluster.router.getShardForWallet(candidate) === targetShardId) {
      const shard = cluster.getShard(targetShardId);
      await shard.wallet.create({
        data: {
          id: candidate,
          userId,
          currency,
          balance: 0n,
          reservedBalance: 0n,
        },
      });
      return candidate;
    }
  }
  throw new Error(`Could not find UUID routing to ${targetShardId}`);
}

export async function cleanupUserData(
  cluster: DatabaseCluster,
  userIds: string[],
): Promise<void> {
  if (userIds.length === 0) return;

  for (const shard of cluster.shards.values()) {
    const wallets = await shard.wallet.findMany({
      where: { userId: { in: userIds } },
      select: { id: true },
    });
    const walletIds = wallets.map((w) => w.id);

    const txs = await shard.transaction.findMany({
      where: {
        OR: [
          { userId: { in: userIds } },
          ...(walletIds.length
            ? [
                { sourceWalletId: { in: walletIds } },
                { destinationWalletId: { in: walletIds } },
              ]
            : []),
        ],
      },
      select: { id: true, sagaId: true },
    });
    const txIds = txs.map((t) => t.id);
    const sagaIds = txs
      .map((t) => t.sagaId)
      .filter((id): id is string => Boolean(id));

    if (txIds.length > 0) {
      // LedgerEntry is protected by immutability trigger in normal operations;
      // test cleanup disables only the user trigger inside a local session if needed,
      // OR better: only clean up in isolated test cleanup with ALTER TABLE DISABLE TRIGGER USER
      await shard.$executeRawUnsafe(
        `ALTER TABLE "LedgerEntry" DISABLE TRIGGER "LedgerEntry_immutable"`,
      );
      try {
        await shard.ledgerEntry.deleteMany({
          where: { transactionId: { in: txIds } },
        });
      } finally {
        await shard.$executeRawUnsafe(
          `ALTER TABLE "LedgerEntry" ENABLE TRIGGER "LedgerEntry_immutable"`,
        );
      }

      await shard.outboxEvent.deleteMany({
        where: { aggregateId: { in: [...txIds, ...sagaIds] } },
      });
      await shard.transaction.deleteMany({
        where: { id: { in: txIds } },
      });
    }

    if (sagaIds.length > 0) {
      await shard.sagaFence.deleteMany({
        where: { sagaId: { in: sagaIds } },
      });
    }

    if (walletIds.length > 0) {
      await shard.wallet.deleteMany({
        where: { id: { in: walletIds } },
      });
    }
  }

  const sagas = await cluster.coord.transferSaga.findMany({
    where: { userId: { in: userIds } },
    select: { id: true },
  });
  const coordSagaIds = sagas.map((s) => s.id);
  const idems = await cluster.coord.idempotencyRecord.findMany({
    where: { userId: { in: userIds } },
    select: { transactionId: true },
  });
  const aggIds = [...coordSagaIds, ...idems.map((i) => i.transactionId)];

  if (coordSagaIds.length > 0) {
    await cluster.coord.transferProjection.deleteMany({
      where: { sagaId: { in: coordSagaIds } },
    });
    await cluster.coord.transferSaga.deleteMany({
      where: { id: { in: coordSagaIds } },
    });
  }

  if (aggIds.length > 0) {
    await cluster.coord.processedEvent.deleteMany({
      where: { aggregateId: { in: aggIds } },
    });
    await cluster.coord.outboxEvent.deleteMany({
      where: { aggregateId: { in: aggIds } },
    });
  }

  await cluster.coord.idempotencyRecord.deleteMany({
    where: { userId: { in: userIds } },
  });
  await cluster.coord.user.deleteMany({
    where: { id: { in: userIds } },
  });
}
