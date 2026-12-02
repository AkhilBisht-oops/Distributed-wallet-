import type {
  FastifyPluginAsync,
  FastifyReply,
  FastifyRequest,
  preHandlerHookHandler,
} from "fastify";
import { z } from "zod";
import type { DatabaseCluster } from "../../db/clients.js";
import type { RedisCoordination } from "../../cache/redis.js";
import {
  DomainError,
  TransactionService,
} from "../../services/transaction.service.js";

type Options = {
  cluster: DatabaseCluster;
  redis: RedisCoordination;
  sagaMaxRetries?: number;
};

const amountSchema = z
  .string()
  .regex(/^[1-9]\d{0,17}$/, "amountPaise must be a positive integer string");

const depositSchema = z
  .object({
    walletId: z.string().uuid(),
    amountPaise: amountSchema,
  })
  .strict();

const withdrawalSchema = depositSchema;

const transferSchema = z
  .object({
    sourceWalletId: z.string().uuid(),
    destinationWalletId: z.string().uuid(),
    amountPaise: amountSchema,
  })
  .strict();

export const transactionRoutes: FastifyPluginAsync<Options> = async (
  app,
  { cluster, redis, sagaMaxRetries = 5 },
) => {
  const txService = new TransactionService(cluster, redis, sagaMaxRetries);

  const authenticate: preHandlerHookHandler = async (request, reply) => {
    try {
      await request.jwtVerify();
    } catch {
      return reply.code(401).send({
        error: "Unauthorized",
        message: "Missing or invalid access token",
      });
    }
  };

  async function handleMutation(
    request: FastifyRequest,
    reply: FastifyReply,
    type: "DEPOSIT" | "WITHDRAWAL" | "TRANSFER",
    input: {
      walletId?: string;
      sourceWalletId?: string;
      destinationWalletId?: string;
      amountPaise: string;
    },
  ) {
    const { sub: userId } = request.user as { sub: string };
    const key = request.headers["idempotency-key"];

    if (typeof key !== "string" || key.length < 8 || key.length > 128) {
      return reply.code(400).send({
        error: "ValidationError",
        message: "Provide an Idempotency-Key header (8–128 characters)",
      });
    }

    try {
      const result = await txService.execute({
        userId,
        idempotencyKey: key,
        type,
        ...input,
      });

      return reply.code(result.statusCode).send(result.body);
    } catch (error) {
      if (error instanceof DomainError) {
        return reply.code(error.statusCode).send({
          error: error.code,
          message: error.message,
        });
      }

      request.log.error({ err: error }, "Transaction execution failed");
      return reply.code(500).send({
        error: "InternalServerError",
        message: "Unable to complete transaction",
      });
    }
  }

  app.post("/deposit", { preHandler: authenticate }, async (request, reply) => {
    const parsed = depositSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "ValidationError",
        details: parsed.error.flatten(),
      });
    }

    return handleMutation(request, reply, "DEPOSIT", parsed.data);
  });

  app.post("/withdraw", { preHandler: authenticate }, async (request, reply) => {
    const parsed = withdrawalSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "ValidationError",
        details: parsed.error.flatten(),
      });
    }

    return handleMutation(request, reply, "WITHDRAWAL", parsed.data);
  });

  app.post("/transfer", { preHandler: authenticate }, async (request, reply) => {
    const parsed = transferSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: "ValidationError",
        details: parsed.error.flatten(),
      });
    }

    return handleMutation(request, reply, "TRANSFER", parsed.data);
  });

  async function lookupTransactionOrSaga(
    request: FastifyRequest,
    reply: FastifyReply,
  ) {
    const parsed = z
      .object({ id: z.string().uuid() })
      .safeParse(request.params);

    if (!parsed.success) {
      return reply.code(400).send({
        error: "ValidationError",
        message: "Transaction ID must be a UUID",
      });
    }

    const user = request.user as { sub: string };
    const txId = parsed.data.id;

    // 1. Check cross-shard TransferSaga first.
    const saga = await cluster.coord.transferSaga.findFirst({
      where: {
        id: txId,
        userId: user.sub,
      },
      include: {
        steps: {
          orderBy: { createdAt: "asc" },
        },
      },
    });

    if (saga) {
      const externalStatus =
        saga.status === "COMPLETED"
          ? "COMPLETED"
          : saga.status === "COMPENSATED"
            ? "COMPENSATED"
            : saga.status === "FAILED"
              ? "FAILED"
              : "PENDING";

      return {
        executionMode: "CROSS_SHARD_ASYNC",
        transaction: {
          id: saga.id,
          transferId: saga.id,
          type: "TRANSFER",
          status: externalStatus,
          sagaState: saga.status,
          amountPaise: saga.amount.toString(),
          currency: saga.currency,
          sourceWalletId: saga.sourceWalletId,
          destinationWalletId: saga.destinationWalletId,
          sourceShard: saga.sourceShard,
          destinationShard: saga.destinationShard,
          sourceReserveTxId: saga.sourceReserveTxId,
          destinationCreditTxId: saga.destinationCreditTxId,
          sourceSettleTxId: saga.sourceSettleTxId,
          compensationTxId: saga.compensationTxId,
          retryCount: saga.retryCount,
          lastError: saga.lastError,
          createdAt: saga.createdAt,
          updatedAt: saga.updatedAt,
          completedAt: saga.completedAt,
          steps: saga.steps.map((s) => ({
            fromStatus: s.fromStatus,
            toStatus: s.toStatus,
            detail: s.detail,
            createdAt: s.createdAt,
          })),
        },
      };
    }

    // 2. Check IdempotencyRecord to route to the owning shard in O(1).
    const idem = await cluster.coord.idempotencyRecord.findFirst({
      where: {
        transactionId: txId,
        userId: user.sub,
      },
      select: { shardId: true },
    });

    if (idem) {
      const shard = cluster.getShard(idem.shardId);
      const transaction = await shard.transaction.findFirst({
        where: {
          id: txId,
          userId: user.sub,
        },
        include: { entries: true },
      });

      if (transaction) {
        return {
          executionMode: "SINGLE_SHARD_ACID",
          shardId: idem.shardId,
          transaction: {
            id: transaction.id,
            type: transaction.type,
            kind: transaction.kind,
            status: transaction.status,
            amountPaise: transaction.amount.toString(),
            currency: transaction.currency,
            sourceWalletId: transaction.sourceWalletId,
            destinationWalletId: transaction.destinationWalletId,
            createdAt: transaction.createdAt,
            entries: transaction.entries.map((entry) => ({
              accountCode: entry.accountCode,
              direction: entry.direction,
              amountPaise: entry.amount.toString(),
            })),
          },
        };
      }
    }

    return reply.code(404).send({
      error: "NotFound",
      message: "Transaction not found",
    });
  }

  // GET /api/transactions/:id
  app.get("/:id", { preHandler: authenticate }, lookupTransactionOrSaga);

  // GET /api/transactions/:id/status (explicit status endpoint for async transfers)
  app.get("/:id/status", { preHandler: authenticate }, lookupTransactionOrSaga);
};
