import Fastify from "fastify";
import cors from "@fastify/cors";
import jwt from "@fastify/jwt";
import type { DatabaseCluster } from "./db/clients.js";
import type { RedisCoordination } from "./cache/redis.js";
import { authRoutes } from "./modules/auth/auth.routes.js";
import { walletRoutes } from "./modules/wallets/wallet.routes.js";
import { transactionRoutes } from "./modules/transactions/transaction.routes.js";
import { reconciliationRoutes } from "./modules/admin/reconciliation.routes.js";

export interface BuildAppOptions {
  jwtSecret: string;
  redis: RedisCoordination;
  adminApiKey?: string;
  corsOrigin?: string;
  instanceId?: string;
  sagaMaxRetries?: number;
  stuckThresholdSeconds?: number;
  logger?: boolean;
}

export function buildApp(cluster: DatabaseCluster, options: BuildAppOptions) {
  if (!options.jwtSecret || Buffer.byteLength(options.jwtSecret, "utf8") < 32) {
    throw new Error("JWT_SECRET must be configured with at least 32 bytes");
  }

  const instanceId = options.instanceId ?? `api-${process.pid}`;

  const app = Fastify({
    logger:
      options.logger === false
        ? false
        : {
            redact: {
              paths: ["req.headers.authorization", "req.headers.x-admin-key"],
              censor: "[REDACTED]",
            },
          },
  });

  app.register(cors, {
    origin:
      !options.corsOrigin || options.corsOrigin === "*"
        ? true
        : options.corsOrigin.split(",").map((s) => s.trim()),
  });

  app.register(jwt, {
    secret: options.jwtSecret,
  });

  app.addHook("onSend", async (_request, reply) => {
    reply.header("X-Instance-Id", instanceId);
  });

  app.register(authRoutes, {
    coord: cluster.coord,
    prefix: "/api/auth",
  });

  app.register(walletRoutes, {
    cluster,
    redis: options.redis,
    prefix: "/api/wallets",
  });

  app.register(transactionRoutes, {
    cluster,
    redis: options.redis,
    sagaMaxRetries: options.sagaMaxRetries ?? 5,
    prefix: "/api/transactions",
  });

  app.register(reconciliationRoutes, {
    cluster,
    adminApiKey: options.adminApiKey,
    defaultThresholdSeconds: options.stuckThresholdSeconds ?? 60,
    prefix: "/api/admin",
  });

  app.get("/health", async (_request, reply) => {
    const [dbHealth, redisStatus] = await Promise.all([
      cluster.healthCheck(),
      options.redis.ping(),
    ]);

    const payload = {
      status: dbHealth.healthy ? "ok" : "error",
      instanceId,
      coordinatorDatabase: dbHealth.coordinator,
      shards: dbHealth.shards,
      redis: redisStatus,
    };

    return reply.code(dbHealth.healthy ? 200 : 503).send(payload);
  });

  return app;
}
