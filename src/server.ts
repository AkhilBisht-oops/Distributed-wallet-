import "dotenv/config";
import { loadConfig } from "./config/env.js";
import { DatabaseCluster } from "./db/clients.js";
import { RedisCoordination } from "./cache/redis.js";
import { buildApp } from "./app.js";

async function start() {
  const config = loadConfig();
  const cluster = DatabaseCluster.fromConfig(
    config.coordDatabaseUrl,
    config.shards,
  );
  const redis = RedisCoordination.create(
    config.redisUrl,
    config.balanceCacheTtlSeconds,
  );

  const app = buildApp(cluster, {
    jwtSecret: config.jwtSecret,
    redis,
    adminApiKey: config.adminApiKey,
    corsOrigin: config.corsOrigin,
    instanceId: config.instanceId,
    sagaMaxRetries: config.sagaMaxRetries,
    stuckThresholdSeconds: config.stuckThresholdSeconds,
  });

  app.addHook("onClose", async () => {
    await redis.disconnect();
    await cluster.disconnectAll();
  });

  try {
    await cluster.connectAll();
    await redis.connect().catch((err) => {
      app.log.warn(
        { err },
        "Redis connection failed on startup; cache/wakeup will degrade gracefully",
      );
    });

    await app.listen({
      port: config.port,
      host: config.host,
    });
  } catch (error) {
    app.log.error(error, "API server startup failed");
    await app.close().catch(() => {});
    process.exitCode = 1;
  }
}

void start();
