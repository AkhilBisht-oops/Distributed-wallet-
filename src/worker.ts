import "dotenv/config";
import pino from "pino";
import { loadConfig } from "./config/env.js";
import { DatabaseCluster } from "./db/clients.js";
import { RedisCoordination } from "./cache/redis.js";
import { SagaCoordinator } from "./services/saga-coordinator.js";
import {
  consumeRedisStreamBatch,
  publishPendingOutboxEvents,
} from "./services/outbox.service.js";

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function startWorker() {
  const config = loadConfig();
  const logger = pino({
    name: "wallet-worker",
    base: { instanceId: config.instanceId },
  });

  const cluster = DatabaseCluster.fromConfig(
    config.coordDatabaseUrl,
    config.shards,
  );
  const redis = RedisCoordination.create(
    config.redisUrl,
    config.balanceCacheTtlSeconds,
  );

  await cluster.connectAll();
  await redis.connect().catch((err) => {
    logger.warn({ err }, "Redis unavailable on worker startup; retrying in loop");
  });

  const coordinator = new SagaCoordinator(cluster, redis);
  let stopping = false;

  const shutdown = (signal: string) => {
    logger.info({ signal }, "Shutting down worker gracefully");
    stopping = true;
  };

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  logger.info(
    {
      shards: cluster.router.getShardIds(),
      sagaPollMs: config.sagaPollIntervalMs,
      outboxPollMs: config.outboxPollIntervalMs,
    },
    "Distributed wallet worker started",
  );

  const sagaLoop = async () => {
    while (!stopping) {
      try {
        const processed = await coordinator.processPendingBatch(25);
        if (processed === 0) {
          await sleep(config.sagaPollIntervalMs);
        }
      } catch (err) {
        logger.error({ err }, "Saga coordinator loop error");
        await sleep(Math.max(config.sagaPollIntervalMs, 500));
      }
    }
  };

  const outboxLoop = async () => {
    while (!stopping) {
      try {
        let totalClaimed = 0;

        const coordStats = await publishPendingOutboxEvents(
          cluster.coord,
          "coordinator",
          redis,
          50,
        );
        totalClaimed += coordStats.claimed;

        for (const [shardId, shard] of cluster.shards.entries()) {
          const stats = await publishPendingOutboxEvents(
            shard,
            shardId,
            redis,
            50,
          );
          totalClaimed += stats.claimed;
        }

        if (redis.client) {
          await consumeRedisStreamBatch(
            cluster.coord,
            redis,
            "wallet-projection-group",
            config.instanceId,
            50,
          );
        }

        if (totalClaimed === 0) {
          await sleep(config.outboxPollIntervalMs);
        }
      } catch (err) {
        logger.error({ err }, "Outbox relay/consumer loop error");
        await sleep(Math.max(config.outboxPollIntervalMs, 500));
      }
    }
  };

  await Promise.all([sagaLoop(), outboxLoop()]);

  await redis.disconnect();
  await cluster.disconnectAll();
  logger.info("Worker stopped cleanly");
}

void startWorker();
