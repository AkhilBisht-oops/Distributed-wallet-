import { timingSafeEqual } from "node:crypto";
import type { FastifyPluginAsync } from "fastify";
import { z } from "zod";
import type { DatabaseCluster } from "../../db/clients.js";
import { ReconciliationService } from "../../services/reconciliation.service.js";

type AdminOptions = {
  cluster: DatabaseCluster;
  adminApiKey?: string;
  defaultThresholdSeconds?: number;
};

function safeCompareSecret(provided: string, expected: string): boolean {
  const a = Buffer.from(provided, "utf8");
  const b = Buffer.from(expected, "utf8");
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

export const reconciliationRoutes: FastifyPluginAsync<AdminOptions> = async (
  app,
  { cluster, adminApiKey, defaultThresholdSeconds = 60 },
) => {
  const service = new ReconciliationService(cluster);

  app.get("/reconciliation", async (request, reply) => {
    if (!adminApiKey) {
      return reply.code(503).send({
        error: "ServiceUnavailable",
        message: "Admin reconciliation API is not configured",
      });
    }

    const headerKey = request.headers["x-admin-key"];
    if (
      typeof headerKey !== "string" ||
      !safeCompareSecret(headerKey, adminApiKey)
    ) {
      return reply.code(401).send({
        error: "Unauthorized",
        message: "Missing or invalid X-Admin-Key",
      });
    }

    const querySchema = z.object({
      stuckThresholdSeconds: z.coerce
        .number()
        .int()
        .min(1)
        .max(86400)
        .default(defaultThresholdSeconds),
    });

    const parsed = querySchema.safeParse(request.query);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "ValidationError",
        details: parsed.error.flatten(),
      });
    }

    const report = await service.run(parsed.data.stuckThresholdSeconds);
    return reply.code(report.healthy ? 200 : 409).send(report);
  });
};
