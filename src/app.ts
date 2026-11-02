
import Fastify from "fastify";
import jwt from "@fastify/jwt";
import type { PrismaClient } from "@prisma/client";
import { authRoutes } from "./modules/auth/auth.routes.js";
import { walletRoutes } from "./modules/wallets/wallet.routes.js";
import { transactionRoutes } from "./modules/transactions/transaction.routes.js";

export function buildApp(
  prisma: PrismaClient,
  jwtSecret = process.env.JWT_SECRET,
) {
  if (!jwtSecret || Buffer.byteLength(jwtSecret, "utf8") < 32) {
    throw new Error(
      "JWT_SECRET must be configured with at least 32 bytes",
    );
  }

  const app = Fastify({
    logger: true,
  });

  app.register(jwt, {
    secret: jwtSecret,
  });

  app.register(walletRoutes, {
    prisma,
    prefix: "/api/wallets",
  });

  app.register(authRoutes, {
    prisma,
    prefix: "/api/auth",
  });

  app.register(transactionRoutes, {
    prisma,
    prefix: "/api/transactions",
  });

  app.get("/health", async (_request, reply) => {
    try {
      await prisma.$queryRaw`SELECT 1`;

      return {
        status: "ok",
        database: "connected",
      };
    } catch {
      return reply.code(503).send({
        status: "error",
        database: "disconnected",
      });
    }
  });

  return app;
}
